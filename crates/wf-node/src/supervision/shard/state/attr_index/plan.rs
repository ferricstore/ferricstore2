//! Multi-attribute and multi-value `IN (...)` query planning backed by
//! [`super::AttrIndex`].
//!
//! Picks the smallest-cardinality complete policy-indexed driver posting list
//! (single `Eq` or multi-value `IN (...)`) and keeps every additional complete
//! indexed `Eq`/`IN` predicate as an in-RAM posting membership pre-filter
//! checked on cold stubs before touching `ColdCache` or cold disk storage.

use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::query::eval::is_stub_field;
use wf_application::commands::flow::query::field::Field;

use super::super::ShardState;
use super::super::catalog::Members;
use super::super::cold::Stub;
use super::query::{AttrFilter, extract_attr_filter};

/// Secondary complete indexed `Eq`/`IN` attribute predicate evaluated purely
/// in RAM against [`super::AttrIndex`] postings before any cold disk read.
pub(in super::super) struct ExtraAttrFilter {
    attr_id: u32,
    values: Vec<Vec<u8>>,
}

/// Candidate scan plan for `FLOW.QUERY`: either narrowed by [`super::AttrIndex`]
/// (with optional deduplication for multi-value `IN` drivers and secondary
/// in-RAM indexed attribute pre-filters) or backed directly by the catalog.
pub(in super::super) struct QueryPlan<'a> {
    pub(in super::super) sets: Vec<&'a Members>,
    pub(in super::super) needs_dedup: bool,
    pub(in super::super) target_part: u32,
    pub(in super::super) extra_filters: Vec<ExtraAttrFilter>,
    /// True when every predicate in `query` is proved purely in RAM by
    /// `satisfies_stub`, the driver posting list, and `extra_filters`.
    pub(in super::super) all_predicates_in_ram: bool,
}

impl<'a> QueryPlan<'a> {
    pub(in super::super) fn empty(target_part: u32) -> Self {
        Self {
            sets: Vec::new(),
            needs_dedup: false,
            target_part,
            extra_filters: Vec::new(),
            all_predicates_in_ram: true,
        }
    }

    pub(in super::super) fn catalog(
        sets: Vec<&'a Members>,
        target_part: u32,
        all_predicates_in_ram: bool,
    ) -> Self {
        Self {
            sets,
            needs_dedup: false,
            target_part,
            extra_filters: Vec::new(),
            all_predicates_in_ram,
        }
    }
}

struct Candidate<'a> {
    weight: usize,
    needs_dedup: bool,
    attr_id: u32,
    values: Vec<Vec<u8>>,
    sets: Vec<&'a Members>,
}

enum Resolved<'a> {
    Incomplete,
    Impossible,
    Ready(Candidate<'a>),
}

impl ShardState {
    fn resolve_plan_candidate<'a>(
        &'a self,
        type_ids: &[u32],
        state_ids: Option<&[u32]>,
        target_part: u32,
        filter: AttrFilter<'_>,
    ) -> Resolved<'a> {
        if !type_ids
            .iter()
            .all(|&tid| self.attr_index.is_complete(tid, filter.name))
        {
            return Resolved::Incomplete;
        }
        if filter.values.is_empty() {
            return Resolved::Impossible;
        }
        let Some(attr_id) = self.attr_index.attr_id(filter.name) else {
            return Resolved::Impossible;
        };
        let mut sets: Vec<&Members> = Vec::new();
        let mut active_values = 0_usize;
        for val in &filter.values {
            let before = sets.len();
            for &type_id in type_ids {
                self.push_type_sets((type_id, target_part, attr_id), state_ids, val, &mut sets);
            }
            if sets.len() > before {
                active_values = active_values.saturating_add(1);
            }
        }
        let weight = sets
            .iter()
            .fold(0_usize, |acc, m| acc.saturating_add(m.len()));
        if weight == 0 {
            return Resolved::Impossible;
        }
        Resolved::Ready(Candidate {
            weight,
            needs_dedup: active_values > 1,
            attr_id,
            values: filter.values,
            sets,
        })
    }

    /// Builds an indexed scan plan when at least one `Eq` or `IN` attribute
    /// predicate is complete across all candidate Flow types in `target_part`.
    pub(in super::super) fn attr_query_plan(
        &self,
        query: &Query,
        target_part: u32,
    ) -> Option<QueryPlan<'_>> {
        if self.attr_index.is_disabled() {
            return None;
        }
        let mut raw_filters: Vec<AttrFilter<'_>> = Vec::new();
        let mut all_predicates_in_ram = true;
        for predicate in &query.predicates {
            if is_stub_field(predicate.field()) {
                continue;
            }
            if let Some(filter) = extract_attr_filter(predicate) {
                raw_filters.push(filter);
            } else {
                all_predicates_in_ram = false;
            }
        }
        if raw_filters.is_empty() {
            return None;
        }
        let type_ids = self.candidate_type_ids(query, target_part);
        if type_ids.is_empty() {
            return Some(QueryPlan::empty(target_part));
        }
        let state_ids: Option<Vec<u32>> = query.only(&Field::State).map(|states| {
            states
                .into_iter()
                .filter_map(|state| self.names.lookup(state))
                .collect()
        });
        let mut candidates: Vec<Candidate<'_>> = Vec::with_capacity(raw_filters.len());
        for filter in raw_filters {
            match self.resolve_plan_candidate(&type_ids, state_ids.as_deref(), target_part, filter)
            {
                Resolved::Incomplete => all_predicates_in_ram = false,
                Resolved::Impossible => return Some(QueryPlan::empty(target_part)),
                Resolved::Ready(cand) => candidates.push(cand),
            }
        }
        if candidates.is_empty() {
            return None;
        }
        let driver_idx = candidates
            .iter()
            .enumerate()
            .min_by_key(|(_, cand)| (cand.weight, usize::from(cand.needs_dedup)))
            .map_or(0, |(idx, _)| idx);
        let driver = candidates.swap_remove(driver_idx);
        candidates.sort_unstable_by_key(|cand| cand.weight);
        let extra_filters = candidates
            .into_iter()
            .map(|cand| ExtraAttrFilter {
                attr_id: cand.attr_id,
                values: cand.values,
            })
            .collect();
        Some(QueryPlan {
            sets: driver.sets,
            needs_dedup: driver.needs_dedup,
            target_part,
            extra_filters,
            all_predicates_in_ram,
        })
    }

    /// Evaluates secondary complete indexed `Eq`/`IN` attribute predicates for
    /// a cold [`Stub`] purely in RAM before touching `ColdCache` or disk.
    pub(in super::super) fn matches_extra_attrs(&self, stub: &Stub, plan: &QueryPlan<'_>) -> bool {
        if plan.extra_filters.is_empty() {
            return true;
        }
        let slot = (stub.updated_at, stub.sequence);
        plan.extra_filters.iter().all(|filter| {
            let bucket = (stub.flow_type, stub.state, plan.target_part, filter.attr_id);
            filter.values.iter().any(|val| {
                self.attr_index
                    .get(bucket, val)
                    .is_some_and(|members| members.contains_key(&slot))
            })
        })
    }
}
