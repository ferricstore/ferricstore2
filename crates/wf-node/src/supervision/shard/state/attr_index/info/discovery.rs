//! Zero-disk [`super::super::AttrIndex`]-backed discovery reads for
//! `FLOW.ATTRIBUTES` (`Kind::Names`) and `FLOW.ATTRIBUTE_VALUES` (`Kind::Values`).

use std::collections::BTreeMap;

use wf_application::commands::flow::info::{self, Read, StateFilter, Tally};
use wf_application::commands::flow::term::Term;

use super::super::super::ShardState;
use super::super::query::decode_scalar_term;
use super::StatsTarget;

fn push_value_tally(
    counts: &mut BTreeMap<Vec<u8>, (Term, u64)>,
    val_wire: &[u8],
    count: u64,
) -> Option<()> {
    if count == 0 {
        return Some(());
    }
    let term = decode_scalar_term(val_wire)?;
    counts.insert(info::inspect(&term), (term, count));
    Some(())
}

impl ShardState {
    fn sum_attr_buckets(
        &self,
        read: &Read,
        (type_id, attr_id): (u32, u32),
        val_wire: &[u8],
        buckets: &[(u32, u32)],
        target: &StatsTarget,
        now: u64,
    ) -> u64 {
        let mut total = 0_u64;
        for &(state_id, pid) in buckets {
            let keep = match *target {
                StatsTarget::Partition(part_id, None) => pid == part_id,
                StatsTarget::Partition(part_id, Some(wanted)) => {
                    pid == part_id && state_id == wanted
                }
                StatsTarget::Auto(wanted) => {
                    wanted.is_none_or(|w| w == state_id)
                        && self.partitions.get(pid).is_some_and(|p| read.covers(p))
                }
            };
            if !keep {
                continue;
            }
            if let Some(m) = self
                .attr_index
                .get((type_id, state_id, pid, attr_id), val_wire)
            {
                total = total.saturating_add(self.count_non_expired(state_id, m, now));
            }
        }
        total
    }

    fn sum_attr_total(
        &self,
        read: &Read,
        type_id: u32,
        attr_id: u32,
        target: &StatsTarget,
        now: u64,
    ) -> u64 {
        if let StatsTarget::Partition(part_id, Some(state_id)) = *target {
            let Some(values) = self
                .attr_index
                .bucket_values((type_id, state_id, part_id, attr_id))
            else {
                return 0;
            };
            return values.values().fold(0_u64, |acc, m| {
                acc.saturating_add(self.count_non_expired(state_id, m, now))
            });
        }
        let Some(by_val) = self.attr_index.attr_value_buckets(type_id, attr_id) else {
            return 0;
        };
        by_val.iter().fold(0_u64, |acc, (val, buckets)| {
            acc.saturating_add(self.sum_attr_buckets(
                read,
                (type_id, attr_id),
                val,
                buckets,
                target,
                now,
            ))
        })
    }

    pub(super) fn tally_indexed_names(
        &self,
        read: &Read,
        type_id: u32,
        state: &StateFilter,
        policy_names: &[String],
        now: u64,
    ) -> Option<Tally> {
        if policy_names.is_empty() {
            return Some(Tally::Names(BTreeMap::new()));
        }
        let authoritative = match state {
            StateFilter::Any => !self.attr_index.is_type_restored_cold(type_id),
            StateFilter::Only(_) => policy_names
                .iter()
                .all(|n| self.attr_index.is_complete(type_id, n)),
        };
        if !authoritative {
            return None;
        }
        let Some(target) = self.resolve_target(read, state) else {
            return Some(Tally::Names(BTreeMap::new()));
        };
        let mut counts = BTreeMap::new();
        for name in policy_names {
            let Some(attr_id) = self.attr_index.attr_id(name) else {
                continue;
            };
            let total = self.sum_attr_total(read, type_id, attr_id, &target, now);
            if total > 0 {
                counts.insert(name.clone(), total);
            }
        }
        Some(Tally::Names(counts))
    }

    pub(super) fn tally_indexed_values(
        &self,
        read: &Read,
        type_id: u32,
        state: &StateFilter,
        attribute: &str,
        policy_names: &[String],
        now: u64,
    ) -> Option<Tally> {
        if !policy_names.iter().any(|n| n == attribute) {
            return Some(Tally::Values(BTreeMap::new()));
        }
        let authoritative = match state {
            StateFilter::Any => !self.attr_index.is_type_restored_cold(type_id),
            StateFilter::Only(_) => self.attr_index.is_complete(type_id, attribute),
        };
        if !authoritative {
            return None;
        }
        let Some(attr_id) = self.attr_index.attr_id(attribute) else {
            return Some(Tally::Values(BTreeMap::new()));
        };
        if self.attr_index.has_neg_zero(type_id, attr_id) {
            return None;
        }
        let Some(target) = self.resolve_target(read, state) else {
            return Some(Tally::Values(BTreeMap::new()));
        };
        let mut counts = BTreeMap::new();
        if let StatsTarget::Partition(part_id, Some(state_id)) = target {
            let Some(values) = self
                .attr_index
                .bucket_values((type_id, state_id, part_id, attr_id))
            else {
                return Some(Tally::Values(counts));
            };
            for (val_wire, members) in values {
                let c = self.count_non_expired(state_id, members, now);
                push_value_tally(&mut counts, val_wire, c)?;
            }
            return Some(Tally::Values(counts));
        }
        if let Some(by_val) = self.attr_index.attr_value_buckets(type_id, attr_id) {
            for (val_wire, buckets) in by_val {
                let c = self.sum_attr_buckets(
                    read,
                    (type_id, attr_id),
                    val_wire,
                    buckets,
                    &target,
                    now,
                );
                push_value_tally(&mut counts, val_wire, c)?;
            }
        }
        Some(Tally::Values(counts))
    }
}
