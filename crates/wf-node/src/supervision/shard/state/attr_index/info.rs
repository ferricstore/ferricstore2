//! Zero-disk [`super::AttrIndex`]-backed reads for `FLOW.STATS` (single scalar,
//! multi-filter `AND`, and multi-value list filters), `FLOW.ATTRIBUTES`, and
//! `FLOW.ATTRIBUTE_VALUES`.

mod discovery;

use wf_application::commands::flow::info::{Kind, Read, Scope, StateFilter, Tally};
use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::flow::term::Term;

use super::super::ShardState;
use super::super::catalog::Members;
use super::super::cold::names::is_terminal_id;
use super::super::records::Placed;
use super::query::encode_term_scalar;

struct StatsCandidate {
    attr_id: u32,
    val_wire: Vec<u8>,
}

enum StatsPlan {
    Fallback,
    Empty,
    Ready(Vec<StatsCandidate>),
}

pub(super) enum StatsTarget {
    Partition(u32, Option<u32>),
    Auto(Option<u32>),
}

impl ShardState {
    fn is_key_expired(&self, key: &super::super::Key, now: u64) -> bool {
        match self.records.get_key(key) {
            Some(Placed::Hot(entry) | Placed::Warm(entry, _)) => self
                .removal_slot(entry)
                .is_some_and(|(until, _)| until <= now),
            Some(Placed::Cold(stub)) => stub.removal <= now,
            None => true,
        }
    }

    fn any_expired_at(&self, state_id: u32, now: u64) -> bool {
        is_terminal_id(state_id)
            && self
                .expiries
                .first_key_value()
                .is_some_and(|((until, _), _)| *until <= now)
    }

    pub(super) fn count_non_expired(&self, state_id: u32, members: &Members, now: u64) -> u64 {
        if !self.any_expired_at(state_id, now) {
            return u64::try_from(members.len()).unwrap_or(u64::MAX);
        }
        let mut count = 0_u64;
        for (_, key) in members.iter() {
            if !self.is_key_expired(key, now) {
                count = count.saturating_add(1);
            }
        }
        count
    }

    pub(super) fn resolve_target(&self, read: &Read, state: &StateFilter) -> Option<StatsTarget> {
        let wanted_state_id = match state {
            StateFilter::Any => None,
            StateFilter::Only(state_bytes) => Some(self.names.lookup(state_bytes)?),
        };
        match &read.scope {
            Scope::Partition(partition) => self
                .partitions
                .lookup(partition)
                .map(|part_id| StatsTarget::Partition(part_id, wanted_state_id)),
            Scope::Auto => Some(StatsTarget::Auto(wanted_state_id)),
        }
    }

    fn count_partition_any(
        &self,
        (type_id, part_id, attr_id): (u32, u32, u32),
        val_wire: &[u8],
        now: u64,
    ) -> u64 {
        let mut total = 0_u64;
        for &(state_id, pid) in self.attr_index.value_buckets(type_id, attr_id, val_wire) {
            if pid == part_id
                && let Some(m) = self
                    .attr_index
                    .get((type_id, state_id, part_id, attr_id), val_wire)
            {
                total = total.saturating_add(self.count_non_expired(state_id, m, now));
            }
        }
        total
    }

    fn count_auto_candidate(
        &self,
        read: &Read,
        (type_id, attr_id, wanted): (u32, u32, Option<u32>),
        val_wire: &[u8],
        now: u64,
    ) -> u64 {
        let mut total = 0_u64;
        for &(state_id, part_id) in self.attr_index.value_buckets(type_id, attr_id, val_wire) {
            let ok = wanted.is_none_or(|w| w == state_id)
                && self.partitions.get(part_id).is_some_and(|p| read.covers(p));
            if ok
                && let Some(m) = self
                    .attr_index
                    .get((type_id, state_id, part_id, attr_id), val_wire)
            {
                total = total.saturating_add(self.count_non_expired(state_id, m, now));
            }
        }
        total
    }

    fn candidate_count(
        &self,
        read: &Read,
        type_id: u32,
        target: &StatsTarget,
        cand: &StatsCandidate,
        now: u64,
    ) -> u64 {
        match *target {
            StatsTarget::Partition(part_id, Some(state_id)) => self
                .attr_index
                .get((type_id, state_id, part_id, cand.attr_id), &cand.val_wire)
                .map_or(0, |m| self.count_non_expired(state_id, m, now)),
            StatsTarget::Partition(part_id, None) => {
                self.count_partition_any((type_id, part_id, cand.attr_id), &cand.val_wire, now)
            }
            StatsTarget::Auto(wanted) => self.count_auto_candidate(
                read,
                (type_id, cand.attr_id, wanted),
                &cand.val_wire,
                now,
            ),
        }
    }

    fn intersect_bucket(
        &self,
        (type_id, state_id, part_id): (u32, u32, u32),
        candidates: &[StatsCandidate],
        now: u64,
    ) -> u64 {
        let mut sets: Vec<&Members> = Vec::with_capacity(candidates.len());
        for cand in candidates {
            let Some(m) = self
                .attr_index
                .get((type_id, state_id, part_id, cand.attr_id), &cand.val_wire)
                .filter(|m| !m.is_empty())
            else {
                return 0;
            };
            sets.push(m);
        }
        sets.sort_unstable_by_key(|m| m.len());
        let Some((&driver, rest)) = sets.split_first() else {
            return 0;
        };
        let check_expired = self.any_expired_at(state_id, now);
        let mut hits = 0_u64;
        for (slot, key) in driver.iter() {
            if rest.iter().all(|m| m.contains_key(slot))
                && (!check_expired || !self.is_key_expired(key, now))
            {
                hits = hits.saturating_add(1);
            }
        }
        hits
    }

    fn intersect_candidates(
        &self,
        read: &Read,
        type_id: u32,
        target: &StatsTarget,
        candidates: &[StatsCandidate],
        driver_idx: usize,
        now: u64,
    ) -> u64 {
        let Some(driver) = candidates.get(driver_idx) else {
            return 0;
        };
        if let StatsTarget::Partition(part_id, Some(state_id)) = *target {
            return self.intersect_bucket((type_id, state_id, part_id), candidates, now);
        }
        let mut total = 0_u64;
        for &(state_id, part_id) in
            self.attr_index
                .value_buckets(type_id, driver.attr_id, &driver.val_wire)
        {
            let keep = match *target {
                StatsTarget::Partition(target_pid, _) => part_id == target_pid,
                StatsTarget::Auto(wanted) => {
                    wanted.is_none_or(|w| w == state_id)
                        && self.partitions.get(part_id).is_some_and(|p| read.covers(p))
                }
            };
            if keep {
                total = total.saturating_add(self.intersect_bucket(
                    (type_id, state_id, part_id),
                    candidates,
                    now,
                ));
            }
        }
        total
    }

    fn build_stats_candidates(
        &self,
        type_id: u32,
        state: &StateFilter,
        filters: &Attributes,
    ) -> StatsPlan {
        if filters.is_empty() {
            return StatsPlan::Fallback;
        }
        let is_single_scalar = filters.len() == 1
            && filters
                .values()
                .next()
                .is_some_and(|v| !matches!(v, Term::List(_)));
        let authoritative = if is_single_scalar && *state == StateFilter::Any {
            !self.attr_index.is_type_restored_cold(type_id)
        } else {
            filters
                .keys()
                .all(|name| self.attr_index.is_complete(type_id, name))
        };
        if !authoritative {
            return StatsPlan::Fallback;
        }
        let mut out = Vec::new();
        for (name, expected) in filters {
            let Some(wires) = filter_wires_for_index(expected) else {
                return StatsPlan::Fallback;
            };
            let Some(attr_id) = self.attr_index.attr_id(name) else {
                return StatsPlan::Empty;
            };
            out.extend(
                wires
                    .into_iter()
                    .map(|val_wire| StatsCandidate { attr_id, val_wire }),
            );
        }
        StatsPlan::Ready(out)
    }

    fn tally_indexed_stats_inner(
        &self,
        read: &Read,
        type_id: u32,
        state: &StateFilter,
        filters: &Attributes,
        now: u64,
    ) -> Option<Tally> {
        let total_candidates: usize = filters
            .values()
            .map(|v| match v {
                Term::List(items) => items.len(),
                _ => 1,
            })
            .sum();
        let candidates = match self.build_stats_candidates(type_id, state, filters) {
            StatsPlan::Fallback => return None,
            StatsPlan::Empty => return Some(Tally::Candidates(vec![(0, 0); total_candidates])),
            StatsPlan::Ready(cands) => cands,
        };
        let Some(target) = self.resolve_target(read, state) else {
            return Some(Tally::Candidates(vec![(0, 0); total_candidates]));
        };
        if let [single] = candidates.as_slice() {
            let count = self.candidate_count(read, type_id, &target, single, now);
            return Some(Tally::Candidates(vec![(count, count)]));
        }
        let found: Vec<u64> = candidates
            .iter()
            .map(|cand| self.candidate_count(read, type_id, &target, cand, now))
            .collect();
        let (driver_idx, &min_found) = found.iter().enumerate().min_by_key(|&(_, count)| count)?;
        let hits = if min_found == 0 {
            0
        } else {
            self.intersect_candidates(read, type_id, &target, &candidates, driver_idx, now)
        };
        Some(Tally::Candidates(
            found.into_iter().map(|f| (f, hits)).collect(),
        ))
    }

    /// Zero-disk [`AttrIndex`] fast path for `FLOW.STATS`, `FLOW.ATTRIBUTES`,
    /// and `FLOW.ATTRIBUTE_VALUES` when the index is authoritative.
    pub(in super::super) fn tally_indexed(
        &self,
        read: &Read,
        type_id: u32,
        policy_names: &[String],
        now: u64,
    ) -> Option<Tally> {
        if self.attr_index.is_disabled() {
            return None;
        }
        match &read.kind {
            Kind::Info => None,
            Kind::Stats { state, filters } => {
                self.tally_indexed_stats_inner(read, type_id, state, filters, now)
            }
            Kind::Names { state, .. } => {
                self.tally_indexed_names(read, type_id, state, policy_names, now)
            }
            Kind::Values {
                state, attribute, ..
            } => self.tally_indexed_values(read, type_id, state, attribute, policy_names, now),
        }
    }
}

/// Validates a `FLOW.STATS` filter value for index-backed execution: a single-
/// element list filter falls back because it does not match scalar attributes
/// in `tally::matches`, whereas a `>= 2`-element distinct list can only be
/// satisfied by a list attribute.
fn filter_wires_for_index(expected: &Term) -> Option<Vec<Vec<u8>>> {
    let Term::List(list) = expected else {
        return encode_term_scalar(expected).map(|wire| vec![wire]);
    };
    let mut uniq: Vec<Vec<u8>> = Vec::with_capacity(list.len());
    let mut all: Vec<Vec<u8>> = Vec::with_capacity(list.len());
    for item in list {
        let wire = encode_term_scalar(item)?;
        if !uniq.contains(&wire) {
            uniq.push(wire.clone());
        }
        all.push(wire);
    }
    (uniq.len() >= 2).then_some(all)
}
