//! In-RAM `FLOW.QUERY COUNT` over [`super::AttrIndex`] postings: single `Eq`,
//! multi-attribute `AND` intersection, and multi-value `IN (...)` union with
//! `sequence` deduplication and optional `updated_at_ms` bounds (zero disk I/O).

use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::query::answer;
use wf_application::commands::flow::query::field::Field;
use wf_application::commands::flow::query::fql::Shape;
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::Partition;

use super::super::ShardState;
use super::super::catalog::Members;
use super::Set;
use super::query::{AttrFilter, extract_attr_filter, is_catalog_predicate};

struct ResolvedFilter {
    attr_id: u32,
    values: Vec<Vec<u8>>,
}

struct BucketSpec {
    type_id: u32,
    state_id: u32,
    target_part: u32,
}

fn parse_count_filters(query: &Query) -> Option<(Vec<AttrFilter<'_>>, bool)> {
    let mut filters = Vec::new();
    let mut has_updated = false;
    for predicate in &query.predicates {
        if is_catalog_predicate(predicate) {
            continue;
        }
        if predicate.field() == &Field::UpdatedAtMs {
            has_updated = true;
            continue;
        }
        filters.push(extract_attr_filter(predicate)?);
    }
    (!filters.is_empty()).then_some((filters, has_updated))
}

fn slot_matches_all(slot: &(u64, u64), others: &[Vec<&Members>]) -> bool {
    others
        .iter()
        .all(|choices| choices.iter().any(|members| members.contains_key(slot)))
}

fn tally_driver_members(
    query: &Query,
    members: &Members,
    bounds: Option<(u64, u64)>,
    other_sets: &[Vec<&Members>],
    mut seen: Option<&mut Set<u64>>,
    (matched, scanned): (&mut usize, &mut usize),
) {
    visit_member_slots(members, bounds, |slot| {
        if let Some(dedup) = seen.as_deref_mut()
            && !dedup.insert(slot.1)
        {
            return;
        }
        *scanned = scanned.saturating_add(1);
        let time_ok = bounds.is_none() || query.matches_updated_at(slot.0);
        if time_ok && slot_matches_all(&slot, other_sets) {
            *matched = matched.saturating_add(1);
        }
    });
}

fn visit_member_slots(
    members: &Members,
    bounds: Option<(u64, u64)>,
    mut visit: impl FnMut((u64, u64)),
) {
    match bounds {
        None => {
            for (&slot, _) in members.iter() {
                visit(slot);
            }
        }
        Some((lo, hi)) => {
            for (&slot, _) in members.range((lo, 0)..=(hi, u64::MAX)) {
                visit(slot);
            }
        }
    }
}

impl ShardState {
    fn filter_weight(
        &self,
        type_ids: &[u32],
        state_ids: Option<&[u32]>,
        target_part: u32,
        filter: &ResolvedFilter,
    ) -> usize {
        let mut total = 0_usize;
        let mut sets: Vec<&Members> = Vec::new();
        for &type_id in type_ids {
            for val in &filter.values {
                sets.clear();
                self.push_type_sets(
                    (type_id, target_part, filter.attr_id),
                    state_ids,
                    val,
                    &mut sets,
                );
                total = sets
                    .iter()
                    .fold(total, |acc, m| acc.saturating_add(m.len()));
            }
        }
        total
    }

    /// Orders filters by ascending `(weight, is_in)` so the smallest posting
    /// set drives the intersection and remaining filters fail fast.
    fn order_filters(
        &self,
        type_ids: &[u32],
        state_ids: Option<&[u32]>,
        target_part: u32,
        resolved: &mut [ResolvedFilter],
    ) {
        let mut keyed: Vec<(usize, usize, usize)> = resolved
            .iter()
            .enumerate()
            .map(|(idx, filter)| {
                let weight = self.filter_weight(type_ids, state_ids, target_part, filter);
                (weight, usize::from(filter.values.len() > 1), idx)
            })
            .collect();
        keyed.sort_unstable_by_key(|&(weight, is_in, _)| (weight, is_in));
        // Permute `resolved` into ascending cardinality order using `attr_id`/swap.
        let order: Vec<usize> = keyed.into_iter().map(|(_, _, idx)| idx).collect();
        let mut pos: Vec<usize> = (0..resolved.len()).collect();
        for (dst, &orig) in order.iter().enumerate() {
            if let Some(src) = pos.iter().position(|&p| p == orig) {
                resolved.swap(dst, src);
                pos.swap(dst, src);
            }
        }
    }

    fn driver_states_for_type(
        &self,
        type_id: u32,
        target_part: u32,
        state_ids: Option<&[u32]>,
        driver: &ResolvedFilter,
    ) -> Vec<u32> {
        if let Some(ids) = state_ids {
            return ids.to_vec();
        }
        let mut states = Vec::new();
        for val in &driver.values {
            states.extend(
                self.attr_index
                    .value_buckets(type_id, driver.attr_id, val)
                    .iter()
                    .filter_map(|&(state_id, part_id)| {
                        (part_id == target_part).then_some(state_id)
                    }),
            );
        }
        states.sort_unstable();
        states.dedup();
        states
    }

    fn bucket_members<'a>(
        &'a self,
        bucket: &BucketSpec,
        filter: &ResolvedFilter,
    ) -> Vec<&'a Members> {
        filter
            .values
            .iter()
            .filter_map(|val| {
                self.attr_index
                    .get(
                        (
                            bucket.type_id,
                            bucket.state_id,
                            bucket.target_part,
                            filter.attr_id,
                        ),
                        val,
                    )
                    .filter(|m| !m.is_empty())
            })
            .collect()
    }

    fn count_bucket_intersection(
        &self,
        query: &Query,
        bucket: &BucketSpec,
        driver: &ResolvedFilter,
        others: &[&ResolvedFilter],
        bounds: Option<(u64, u64)>,
    ) -> (usize, usize) {
        let driver_sets = self.bucket_members(bucket, driver);
        if driver_sets.is_empty() {
            return (0, 0);
        }
        let mut other_sets: Vec<Vec<&Members>> = Vec::with_capacity(others.len());
        for filter in others {
            let sets = self.bucket_members(bucket, filter);
            if sets.is_empty() {
                return (0, 0);
            }
            other_sets.push(sets);
        }
        let need_dedup = driver_sets.len() > 1;
        let mut seen: Set<u64> = Set::default();
        let (mut matched, mut scanned) = (0_usize, 0_usize);
        for members in driver_sets {
            tally_driver_members(
                query,
                members,
                bounds,
                &other_sets,
                need_dedup.then_some(&mut seen),
                (&mut matched, &mut scanned),
            );
        }
        (matched, scanned)
    }

    fn count_single_eq(
        &self,
        query: &Query,
        target_part: u32,
        filter: &AttrFilter<'_>,
        has_updated: bool,
    ) -> Option<Term> {
        let [val_wire] = filter.values.as_slice() else {
            return None;
        };
        let sets = self.indexed_sets_for(query, target_part, filter.name, val_wire)?;
        if !has_updated {
            let total = sets
                .into_iter()
                .fold(0_usize, |acc, members| acc.saturating_add(members.len()));
            return Some(answer::count_with_usage(query, total, total));
        }
        let Some((lo, hi)) = query.updated_at_range() else {
            return Some(answer::count_with_usage(query, 0, 0));
        };
        let (mut matched, mut scanned) = (0_usize, 0_usize);
        for members in sets {
            visit_member_slots(members, Some((lo, hi)), |slot| {
                scanned = scanned.saturating_add(1);
                matched = matched.saturating_add(usize::from(query.matches_updated_at(slot.0)));
            });
        }
        Some(answer::count_with_usage(query, matched, scanned))
    }

    /// In-RAM `FLOW.QUERY COUNT` when every predicate is catalog + optional
    /// `updated_at_ms` + one or more complete indexed `Eq`/`In` attributes.
    pub(in super::super) fn fast_count_indexed(
        &self,
        query: &Query,
        partition: &Partition,
    ) -> Option<Term> {
        if self.attr_index.is_disabled() || query.shape != Shape::Count || query.cursor.is_some() {
            return None;
        }
        if query
            .only(&Field::PartitionKey)
            .is_none_or(|keys| keys.len() != 1)
        {
            return None;
        }
        let (filters, has_updated) = parse_count_filters(query)?;
        let Some(target_part) = self.partitions.lookup(partition) else {
            return Some(answer::count_with_usage(query, 0, 0));
        };
        if let [single] = filters.as_slice()
            && single.values.len() == 1
        {
            return self.count_single_eq(query, target_part, single, has_updated);
        }
        let type_ids = self.candidate_type_ids(query, target_part);
        if type_ids.is_empty() {
            return Some(answer::count_with_usage(query, 0, 0));
        }
        let all_complete = filters.iter().all(|f| {
            type_ids
                .iter()
                .all(|&tid| self.attr_index.is_complete(tid, f.name))
        });
        if !all_complete {
            return None;
        }
        let bounds = if has_updated {
            let Some(range) = query.updated_at_range() else {
                return Some(answer::count_with_usage(query, 0, 0));
            };
            Some(range)
        } else {
            None
        };
        let mut resolved = Vec::with_capacity(filters.len());
        for f in filters {
            if f.values.is_empty() {
                return Some(answer::count_with_usage(query, 0, 0));
            }
            let Some(attr_id) = self.attr_index.attr_id(f.name) else {
                return Some(answer::count_with_usage(query, 0, 0));
            };
            resolved.push(ResolvedFilter {
                attr_id,
                values: f.values,
            });
        }
        let state_ids: Option<Vec<u32>> = query.only(&Field::State).map(|states| {
            states
                .into_iter()
                .filter_map(|state| self.names.lookup(state))
                .collect()
        });
        self.order_filters(&type_ids, state_ids.as_deref(), target_part, &mut resolved);
        let (driver, rest) = resolved.split_first()?;
        let others: Vec<&ResolvedFilter> = rest.iter().collect();
        let (mut matched, mut scanned) = (0_usize, 0_usize);
        for &type_id in &type_ids {
            for state_id in
                self.driver_states_for_type(type_id, target_part, state_ids.as_deref(), driver)
            {
                let bucket = BucketSpec {
                    type_id,
                    state_id,
                    target_part,
                };
                let (m, s) =
                    self.count_bucket_intersection(query, &bucket, driver, &others, bounds);
                matched = matched.saturating_add(m);
                scanned = scanned.saturating_add(s);
            }
        }
        Some(answer::count_with_usage(query, matched, scanned))
    }
}
