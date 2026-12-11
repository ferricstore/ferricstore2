//! Non-native collection and general count query execution with in-RAM
//! stub-only top-k selection and chunked coalesced cold batch scans.

use wf_application::commands::flow::query::eval::{
    BoundedTopK, OrderPrefix, RowRef, finish_page, is_stub_only_order, is_stub_only_predicates,
    project_row, satisfies_row, satisfies_stub,
};
use wf_application::commands::flow::query::field::Field;
use wf_application::commands::flow::query::fql::Shape;
use wf_application::commands::flow::query::{Failure, Query, answer};
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::Partition;
use wf_storage::cold::Location;

use super::super::super::image::project::scan_query_row;
use super::super::catalog::Members;
use super::super::key::KeyRef;
use super::super::records::Placed;
use super::super::{Key, ShardState};
use super::entry_row_ref;

const COLD_SCAN_BATCH: usize = 1024;

fn offer_matching_row(query: &Query, row: &RowRef<'_>, topk: &mut BoundedTopK<Term>) {
    if !satisfies_row(query, row) {
        return;
    }
    let prefix = OrderPrefix::of_row(row, &query.order_by);
    topk.offer(prefix, row.id, || {
        project_row(row, query.projection.as_deref())
    });
}

pub(super) fn visit_members<'a>(
    members: &'a Members,
    (lo, hi): (u64, u64),
    mut visit: impl FnMut(&'a Key),
) {
    if lo == 0 && hi == u64::MAX {
        for (_, key) in members.iter() {
            visit(key);
        }
    } else {
        for (_, key) in members.range((lo, 0)..=(hi, u64::MAX)) {
            visit(key);
        }
    }
}

impl ShardState {
    /// Executes non-native `Shape::Collection`, general `Shape::Count`, and
    /// `run_id IN (...)` queries.
    pub(super) fn scan_collection_or_count(
        &self,
        query: &Query,
        partition: &Partition,
        now: u64,
    ) -> Result<Term, Failure> {
        if let Some(run_ids) = query.only(&Field::RunId) {
            return if query.shape == Shape::Count {
                Ok(self.count_run_ids(query, partition, &run_ids))
            } else {
                self.collect_run_ids(query, partition, &run_ids, now)
            };
        }
        let Some(bounds) = query.updated_at_range() else {
            return if query.shape == Shape::Count {
                Ok(answer::count_with_usage(query, 0, 0))
            } else {
                let _ = BoundedTopK::<Term>::new(query, &self.cursor_key, now)?;
                Ok(finish_page(query, Vec::new(), (&self.cursor_key, now), 0))
            };
        };
        let sets = self.query_sets(query, partition);
        if query.shape == Shape::Count {
            return Ok(self.scan_count(query, &sets, bounds));
        }
        if is_stub_only_predicates(query)
            && is_stub_only_order(query)
            && let Some(page) = self.scan_stub_topk(query, &sets, bounds, now)?
        {
            return Ok(page);
        }
        self.scan_general_topk(query, &sets, bounds, now)
    }

    fn count_run_ids(&self, query: &Query, partition: &Partition, run_ids: &[&[u8]]) -> Term {
        let (mut matched, mut scanned, mut cold_locs) = (0_usize, 0_usize, Vec::new());
        for &id in run_ids {
            if let Some((stored, slot)) = self.records.get_key_value(&KeyRef::new(partition, id)) {
                self.visit_count_slot(
                    query,
                    stored,
                    &slot,
                    false,
                    (&mut matched, &mut scanned, &mut cold_locs),
                );
            }
        }
        self.flush_count_cold(query, &cold_locs, &mut matched, &mut scanned);
        answer::count_with_usage(query, matched, scanned)
    }

    fn collect_run_ids(
        &self,
        query: &Query,
        partition: &Partition,
        run_ids: &[&[u8]],
        now: u64,
    ) -> Result<Term, Failure> {
        let mut topk = BoundedTopK::<Term>::new(query, &self.cursor_key, now)?;
        let (mut scanned, mut cold_locs) = (0_usize, Vec::new());
        for &id in run_ids {
            if let Some((stored, slot)) = self.records.get_key_value(&KeyRef::new(partition, id)) {
                self.visit_topk_slot(
                    query,
                    stored,
                    &slot,
                    &mut topk,
                    &mut scanned,
                    &mut cold_locs,
                );
            }
        }
        self.flush_topk_cold(query, &cold_locs, &mut topk, &mut scanned);
        Ok(finish_page(
            query,
            topk.into_sorted_vec(),
            (&self.cursor_key, now),
            scanned,
        ))
    }

    fn visit_count_slot(
        &self,
        query: &Query,
        key: &Key,
        slot: &Placed<'_>,
        stub_only: bool,
        (matched, scanned, cold_locs): (&mut usize, &mut usize, &mut Vec<Location>),
    ) {
        match slot {
            Placed::Hot(entry) | Placed::Warm(entry, _) => {
                *scanned = scanned.saturating_add(1);
                let hit = satisfies_row(query, &entry_row_ref(key, entry));
                *matched = matched.saturating_add(usize::from(hit));
            }
            Placed::Cold(stub) => {
                let Some(srow) = self.stub_row(key, stub) else {
                    return;
                };
                if !satisfies_stub(query, &srow) {
                    *scanned = scanned.saturating_add(1);
                    return;
                }
                if stub_only {
                    *scanned = scanned.saturating_add(1);
                    *matched = matched.saturating_add(1);
                    return;
                }
                let loc = stub.location();
                if let Some(cached) = self.cold.cache.borrow().get(&loc) {
                    *scanned = scanned.saturating_add(1);
                    let hit = satisfies_row(query, &entry_row_ref(key, &cached));
                    *matched = matched.saturating_add(usize::from(hit));
                    return;
                }
                cold_locs.push(loc);
                if cold_locs.len() >= COLD_SCAN_BATCH {
                    self.flush_count_cold(query, cold_locs, matched, scanned);
                    cold_locs.clear();
                }
            }
        }
    }

    fn visit_topk_slot(
        &self,
        query: &Query,
        key: &Key,
        slot: &Placed<'_>,
        topk: &mut BoundedTopK<Term>,
        scanned: &mut usize,
        cold_locs: &mut Vec<Location>,
    ) {
        match slot {
            Placed::Hot(entry) | Placed::Warm(entry, _) => {
                *scanned = scanned.saturating_add(1);
                offer_matching_row(query, &entry_row_ref(key, entry), topk);
            }
            Placed::Cold(stub) => {
                if let Some(srow) = self.stub_row(key, stub)
                    && !satisfies_stub(query, &srow)
                {
                    *scanned = scanned.saturating_add(1);
                    return;
                }
                let loc = stub.location();
                if let Some(cached) = self.cold.cache.borrow().get(&loc) {
                    *scanned = scanned.saturating_add(1);
                    offer_matching_row(query, &entry_row_ref(key, &cached), topk);
                    return;
                }
                cold_locs.push(loc);
                if cold_locs.len() >= COLD_SCAN_BATCH {
                    self.flush_topk_cold(query, cold_locs, topk, scanned);
                    cold_locs.clear();
                }
            }
        }
    }

    fn visit_count_key(
        &self,
        query: &Query,
        key: &Key,
        stub_only: bool,
        state: (&mut usize, &mut usize, &mut Vec<Location>),
    ) {
        if let Some(slot) = self.records.get(key) {
            self.visit_count_slot(query, key, &slot, stub_only, state);
        }
    }

    fn visit_topk_key(
        &self,
        query: &Query,
        key: &Key,
        topk: &mut BoundedTopK<Term>,
        scanned: &mut usize,
        cold_locs: &mut Vec<Location>,
    ) {
        if let Some(slot) = self.records.get(key) {
            self.visit_topk_slot(query, key, &slot, topk, scanned, cold_locs);
        }
    }

    fn scan_count(&self, query: &Query, sets: &[&Members], bounds: (u64, u64)) -> Term {
        let stub_only = is_stub_only_predicates(query);
        let (mut matched, mut scanned, mut cold_locs) = (0_usize, 0_usize, Vec::new());
        for &members in sets {
            visit_members(members, bounds, |key| {
                self.visit_count_key(
                    query,
                    key,
                    stub_only,
                    (&mut matched, &mut scanned, &mut cold_locs),
                );
            });
        }
        self.flush_count_cold(query, &cold_locs, &mut matched, &mut scanned);
        answer::count_with_usage(query, matched, scanned)
    }

    fn flush_count_cold(
        &self,
        query: &Query,
        locs: &[Location],
        matched: &mut usize,
        scanned: &mut usize,
    ) {
        if locs.is_empty() {
            return;
        }
        let mut reader = self.cold.reader.borrow_mut();
        reader.read_batch_best_effort(locs, |_, bytes| {
            let Ok(row) = scan_query_row(bytes) else {
                return;
            };
            *scanned = scanned.saturating_add(1);
            *matched = matched.saturating_add(usize::from(satisfies_row(query, &row)));
        });
    }

    fn scan_general_topk(
        &self,
        query: &Query,
        sets: &[&Members],
        bounds: (u64, u64),
        now: u64,
    ) -> Result<Term, Failure> {
        let mut topk = BoundedTopK::<Term>::new(query, &self.cursor_key, now)?;
        let (mut scanned, mut cold_locs) = (0_usize, Vec::new());
        for &members in sets {
            visit_members(members, bounds, |key| {
                self.visit_topk_key(query, key, &mut topk, &mut scanned, &mut cold_locs);
            });
        }
        self.flush_topk_cold(query, &cold_locs, &mut topk, &mut scanned);
        Ok(finish_page(
            query,
            topk.into_sorted_vec(),
            (&self.cursor_key, now),
            scanned,
        ))
    }

    fn flush_topk_cold(
        &self,
        query: &Query,
        locs: &[Location],
        topk: &mut BoundedTopK<Term>,
        scanned: &mut usize,
    ) {
        if locs.is_empty() {
            return;
        }
        let mut reader = self.cold.reader.borrow_mut();
        reader.read_batch_best_effort(locs, |_, bytes| {
            let Ok(row) = scan_query_row(bytes) else {
                return;
            };
            *scanned = scanned.saturating_add(1);
            offer_matching_row(query, &row, topk);
        });
    }
}
