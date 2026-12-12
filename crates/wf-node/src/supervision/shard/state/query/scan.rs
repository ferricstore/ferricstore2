//! Non-native collection and general count query execution with in-RAM
//! stub-only / stub-ranked top-k selection, multi-attribute pre-filtering,
//! and chunked coalesced cold batch scans.

mod helpers;

use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::query::eval::{
    BoundedTopK, is_stub_only_order, needs_state_meta, satisfies_row, satisfies_stub,
};
use wf_application::commands::flow::query::field::Field;
use wf_application::commands::flow::query::fql::Shape;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_storage::cold::Location;

use super::super::super::image::project::scan_query_row_selective;
use super::super::attr_index::QueryPlan;
use super::super::key::KeyRef;
use super::super::records::Placed;
use super::super::{Key, ShardState};
use super::entry_row_ref;
use super::sink::QuerySink;

pub(super) use helpers::{
    TopKItem, offer_hot_row, offer_projected_row, prefer_reverse_scan, visit_plan_keys,
};

pub(super) const COLD_SCAN_BATCH: usize = 1024;

#[derive(Clone, Copy)]
struct ScanCtx<'a> {
    query: &'a Query,
    plan: Option<&'a QueryPlan<'a>>,
    has_cache: bool,
    need_state_meta: bool,
}

impl ShardState {
    fn scan_ctx<'a>(&self, query: &'a Query, plan: Option<&'a QueryPlan<'a>>) -> ScanCtx<'a> {
        ScanCtx {
            query,
            plan,
            has_cache: !self.cold.cache.borrow().is_empty(),
            need_state_meta: needs_state_meta(query),
        }
    }

    /// Executes non-native `Shape::Collection`, general `Shape::Count`, and
    /// `run_id IN (...)` queries.
    pub(super) fn scan_collection_or_count_with<S: QuerySink>(
        &self,
        query: &Query,
        partition: &Partition,
        now: u64,
        sink: &mut S,
    ) -> Result<S::Answer, ServiceError> {
        if let Some(run_ids) = query.only(&Field::RunId) {
            return if query.shape == Shape::Count {
                let (matched, scanned) = self.count_run_ids(query, partition, &run_ids);
                sink.finish_count(query, matched, scanned)
            } else {
                self.collect_run_ids_with(query, partition, &run_ids, now, sink)
            };
        }
        let Some(bounds) = query.updated_at_range() else {
            return if query.shape == Shape::Count {
                sink.finish_count(query, 0, 0)
            } else {
                let _ = BoundedTopK::<()>::new(query, &self.cursor_key, now)
                    .map_err(|failure| ServiceError::Query(Box::new(failure)))?;
                sink.finish_topk(query, Vec::new(), (&self.cursor_key, now), 0)
            };
        };
        let plan = self.query_plan(query, partition);
        if query.shape == Shape::Count {
            let (matched, scanned) = self.scan_count(query, &plan, bounds);
            return sink.finish_count(query, matched, scanned);
        }
        if plan.all_predicates_in_ram
            && is_stub_only_order(query)
            && let Some(page) = self.scan_stub_topk_with(query, &plan, bounds, now, sink)?
        {
            return Ok(page);
        }
        if is_stub_only_order(query) {
            return self.scan_ranked_cold_topk_with(query, &plan, bounds, now, sink);
        }
        self.scan_general_topk_with(query, &plan, bounds, now, sink)
    }

    fn count_run_ids(
        &self,
        query: &Query,
        partition: &Partition,
        run_ids: &[&[u8]],
    ) -> (usize, usize) {
        let ctx = self.scan_ctx(query, None);
        let (mut matched, mut scanned, mut cold_locs) = (0_usize, 0_usize, Vec::new());
        for &id in run_ids {
            if let Some((stored, slot)) = self.records.get_key_value(&KeyRef::new(partition, id)) {
                self.visit_count_slot(
                    ctx,
                    stored,
                    &slot,
                    false,
                    (&mut matched, &mut scanned, &mut cold_locs),
                );
            }
        }
        self.flush_count_cold(ctx, &cold_locs, &mut matched, &mut scanned);
        (matched, scanned)
    }

    fn collect_run_ids_with<S: QuerySink>(
        &self,
        query: &Query,
        partition: &Partition,
        run_ids: &[&[u8]],
        now: u64,
        sink: &S,
    ) -> Result<S::Answer, ServiceError> {
        let ctx = self.scan_ctx(query, None);
        let mut topk = BoundedTopK::<TopKItem<'_, S::TopKRow>>::new(query, &self.cursor_key, now)
            .map_err(|failure| ServiceError::Query(Box::new(failure)))?;
        let (mut scanned, mut cold_locs) = (0_usize, Vec::new());
        for &id in run_ids {
            if let Some((stored, slot)) = self.records.get_key_value(&KeyRef::new(partition, id)) {
                self.visit_topk_slot(
                    ctx,
                    stored,
                    &slot,
                    (&mut topk, &mut scanned, &mut cold_locs),
                    sink,
                );
            }
        }
        self.flush_topk_cold(
            query,
            ctx.need_state_meta,
            &cold_locs,
            &mut topk,
            &mut scanned,
            sink,
        );
        sink.finish_topk(
            query,
            topk.into_sorted_vec(),
            (&self.cursor_key, now),
            scanned,
        )
    }

    fn visit_count_slot(
        &self,
        ctx: ScanCtx<'_>,
        key: &Key,
        slot: &Placed<'_>,
        stub_only: bool,
        (matched, scanned, cold_locs): (&mut usize, &mut usize, &mut Vec<Location>),
    ) {
        match slot {
            Placed::Hot(entry) | Placed::Warm(entry, _) => {
                *scanned = scanned.saturating_add(1);
                let hit = satisfies_row(ctx.query, &entry_row_ref(key, entry));
                *matched = matched.saturating_add(usize::from(hit));
            }
            Placed::Cold(stub) => {
                let Some(srow) = self.stub_row(key, stub) else {
                    return;
                };
                if !satisfies_stub(ctx.query, &srow)
                    || ctx
                        .plan
                        .is_some_and(|plan| !self.matches_extra_attrs(stub, plan))
                {
                    *scanned = scanned.saturating_add(1);
                    return;
                }
                if stub_only {
                    *scanned = scanned.saturating_add(1);
                    *matched = matched.saturating_add(1);
                    return;
                }
                let loc = stub.location();
                if ctx.has_cache
                    && let Some(cached) = self.cold.cache.borrow().get(&loc)
                {
                    *scanned = scanned.saturating_add(1);
                    let hit = satisfies_row(ctx.query, &entry_row_ref(key, &cached));
                    *matched = matched.saturating_add(usize::from(hit));
                    return;
                }
                cold_locs.push(loc);
                if cold_locs.len() >= COLD_SCAN_BATCH {
                    self.flush_count_cold(ctx, cold_locs, matched, scanned);
                    cold_locs.clear();
                }
            }
        }
    }

    fn visit_topk_slot<'a, S: QuerySink>(
        &'a self,
        ctx: ScanCtx<'_>,
        key: &'a Key,
        slot: &Placed<'a>,
        (topk, scanned, cold_locs): (
            &mut BoundedTopK<TopKItem<'a, S::TopKRow>>,
            &mut usize,
            &mut Vec<Location>,
        ),
        sink: &S,
    ) {
        match *slot {
            Placed::Hot(entry) | Placed::Warm(entry, _) => {
                *scanned = scanned.saturating_add(1);
                offer_hot_row(ctx.query, key, entry, topk);
            }
            Placed::Cold(stub) => {
                if let Some(srow) = self.stub_row(key, stub)
                    && !satisfies_stub(ctx.query, &srow)
                {
                    *scanned = scanned.saturating_add(1);
                    return;
                }
                if ctx
                    .plan
                    .is_some_and(|plan| !self.matches_extra_attrs(stub, plan))
                {
                    *scanned = scanned.saturating_add(1);
                    return;
                }
                let loc = stub.location();
                if ctx.has_cache
                    && let Some(cached) = self.cold.cache.borrow().get(&loc)
                {
                    *scanned = scanned.saturating_add(1);
                    offer_projected_row(ctx.query, &entry_row_ref(key, &cached), topk, sink);
                    return;
                }
                cold_locs.push(loc);
                if cold_locs.len() >= COLD_SCAN_BATCH {
                    self.flush_topk_cold(
                        ctx.query,
                        ctx.need_state_meta,
                        cold_locs,
                        topk,
                        scanned,
                        sink,
                    );
                    cold_locs.clear();
                }
            }
        }
    }

    fn scan_count(
        &self,
        query: &Query,
        plan: &QueryPlan<'_>,
        bounds: (u64, u64),
    ) -> (usize, usize) {
        let ctx = self.scan_ctx(query, Some(plan));
        let stub_only = plan.all_predicates_in_ram;
        let (mut matched, mut scanned, mut cold_locs) = (0_usize, 0_usize, Vec::new());
        visit_plan_keys(&plan.sets, bounds, plan.needs_dedup, false, |key| {
            if let Some(slot) = self.records.get_key(key) {
                self.visit_count_slot(
                    ctx,
                    key,
                    &slot,
                    stub_only,
                    (&mut matched, &mut scanned, &mut cold_locs),
                );
            }
        });
        self.flush_count_cold(ctx, &cold_locs, &mut matched, &mut scanned);
        (matched, scanned)
    }

    fn flush_count_cold(
        &self,
        ctx: ScanCtx<'_>,
        locs: &[Location],
        matched: &mut usize,
        scanned: &mut usize,
    ) {
        if locs.is_empty() {
            return;
        }
        #[cfg(test)]
        self.cold.note_disk_reads(locs.len());
        let mut reader = self.cold.reader.borrow_mut();
        reader.read_batch_best_effort(locs, |_, bytes| {
            let Ok(row) = scan_query_row_selective(bytes, ctx.need_state_meta, false) else {
                return;
            };
            *scanned = scanned.saturating_add(1);
            *matched = matched.saturating_add(usize::from(satisfies_row(ctx.query, &row)));
        });
    }

    fn scan_general_topk_with<S: QuerySink>(
        &self,
        query: &Query,
        plan: &QueryPlan<'_>,
        bounds: (u64, u64),
        now: u64,
        sink: &S,
    ) -> Result<S::Answer, ServiceError> {
        let ctx = self.scan_ctx(query, Some(plan));
        let mut topk = BoundedTopK::<TopKItem<'_, S::TopKRow>>::new(query, &self.cursor_key, now)
            .map_err(|failure| ServiceError::Query(Box::new(failure)))?;
        let (mut scanned, mut cold_locs) = (0_usize, Vec::new());
        let reverse = prefer_reverse_scan(query);
        visit_plan_keys(&plan.sets, bounds, plan.needs_dedup, reverse, |key| {
            if let Some(slot) = self.records.get_key(key) {
                self.visit_topk_slot(
                    ctx,
                    key,
                    &slot,
                    (&mut topk, &mut scanned, &mut cold_locs),
                    sink,
                );
            }
        });
        self.flush_topk_cold(
            query,
            ctx.need_state_meta,
            &cold_locs,
            &mut topk,
            &mut scanned,
            sink,
        );
        sink.finish_topk(
            query,
            topk.into_sorted_vec(),
            (&self.cursor_key, now),
            scanned,
        )
    }

    pub(super) fn flush_topk_cold<S: QuerySink>(
        &self,
        query: &Query,
        need_state_meta: bool,
        locs: &[Location],
        topk: &mut BoundedTopK<TopKItem<'_, S::TopKRow>>,
        scanned: &mut usize,
        sink: &S,
    ) {
        if locs.is_empty() {
            return;
        }
        #[cfg(test)]
        self.cold.note_disk_reads(locs.len());
        let mut reader = self.cold.reader.borrow_mut();
        reader.read_batch_best_effort(locs, |_, bytes| {
            let Ok(row) = scan_query_row_selective(bytes, need_state_meta, true) else {
                return;
            };
            *scanned = scanned.saturating_add(1);
            offer_projected_row(query, &row, topk, sink);
        });
    }
}
