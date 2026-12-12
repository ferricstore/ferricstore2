//! In-RAM stub-only and stub-ranked top-k selection for non-native `FLOW.QUERY`
//! collection queries (e.g. `ORDER BY priority DESC, updated_at_ms DESC LIMIT
//! 50`), pruning cold disk reads using stub `OrderPrefix` bounds and reading
//! surviving cold candidates in best-rank-first adaptive batches.

use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::query::eval::{
    BoundedTopK, OrderPrefix, SmallSortKey, needs_state_meta, satisfies_row, satisfies_stub,
};
use wf_application::commands::queue::ServiceError;
use wf_storage::cold::Location;

use super::super::super::image::project::scan_query_row_selective;
use super::super::attr_index::QueryPlan;
use super::super::catalog::Members;
use super::super::records::Placed;
use super::super::{Entry, Key, ShardState};
use super::entry_row_ref;
use super::scan::{
    COLD_SCAN_BATCH, TopKItem, offer_hot_row, offer_projected_row, prefer_reverse_scan,
    visit_plan_keys,
};
use super::sink::{QuerySink, StubProjected, StubSlot};

enum StubWinner<'a> {
    Hot(&'a Key, &'a Entry),
    Cold(&'a Key, Location),
}

struct StubWinnersOut<'a, R> {
    projected: Vec<Option<(SmallSortKey, StubProjected<'a, R>)>>,
    cold_locs: Vec<Location>,
    cold_slots: Vec<(usize, SmallSortKey)>,
}

struct ColdCandidate<'a> {
    prefix: OrderPrefix,
    loc: Location,
    key: &'a Key,
}

struct RankedState<'a, R> {
    topk: BoundedTopK<TopKItem<'a, R>>,
    scanned: usize,
    cold_candidates: Vec<ColdCandidate<'a>>,
    unranked_locs: Vec<Location>,
}

impl ShardState {
    fn visit_stub_topk_key<'a>(
        &'a self,
        query: &Query,
        plan: &QueryPlan<'_>,
        key: &'a Key,
        topk: &mut BoundedTopK<StubWinner<'a>>,
        (scanned, saw_unranked): (&mut usize, &mut bool),
    ) {
        match self.records.get_key(key) {
            Some(Placed::Hot(entry) | Placed::Warm(entry, _)) => {
                *scanned = scanned.saturating_add(1);
                let row = entry_row_ref(key, entry);
                if satisfies_row(query, &row) {
                    let prefix = OrderPrefix::of_row(&row, &query.order_by);
                    topk.offer(prefix, row.id, || StubWinner::Hot(key, entry));
                }
            }
            Some(Placed::Cold(stub)) => {
                *scanned = scanned.saturating_add(1);
                let Some(srow) = self.stub_row(key, stub) else {
                    *saw_unranked = true;
                    return;
                };
                if satisfies_stub(query, &srow) && self.matches_extra_attrs(stub, plan) {
                    let prefix = OrderPrefix::of_stub(&srow, &query.order_by);
                    let loc = stub.location();
                    topk.offer(prefix, srow.id, || StubWinner::Cold(key, loc));
                }
            }
            None => {}
        }
    }

    fn read_cold_winners<S: QuerySink>(
        &self,
        query: &Query,
        need_state_meta: bool,
        (cold_locs, cold_slots): (&[Location], &[(usize, SmallSortKey)]),
        projected: &mut [StubSlot<'_, S::WalkRow>],
        sink: &mut S,
    ) -> usize {
        let mut decoded = 0_usize;
        #[cfg(test)]
        self.cold.note_disk_reads(cold_locs.len());
        let mut reader = self.cold.reader.borrow_mut();
        reader.read_batch_best_effort(cold_locs, |idx, bytes| {
            let Ok(row) = scan_query_row_selective(bytes, need_state_meta, true) else {
                return;
            };
            let Some(&(slot, sort_key)) = cold_slots.get(idx) else {
                return;
            };
            let Some(encoded) = sink.project_walk_row(query, &row) else {
                return;
            };
            if let Some(out) = projected.get_mut(slot) {
                *out = Some((sort_key, StubProjected::Cold(encoded)));
                decoded = decoded.saturating_add(1);
            }
        });
        decoded
    }

    fn resolve_stub_winner<'a, R>(
        &self,
        has_cache: bool,
        (sort_key, winner): (SmallSortKey, StubWinner<'a>),
        out: &mut StubWinnersOut<'a, R>,
    ) {
        match winner {
            StubWinner::Hot(key, entry) => {
                out.projected
                    .push(Some((sort_key, StubProjected::Hot(key, entry))));
            }
            StubWinner::Cold(key, loc) => {
                if has_cache && let Some(cached) = self.cold.cache.borrow().get(&loc) {
                    out.projected
                        .push(Some((sort_key, StubProjected::Cached(key, cached))));
                    return;
                }
                let slot = out.projected.len();
                out.projected.push(None);
                out.cold_locs.push(loc);
                out.cold_slots.push((slot, sort_key));
            }
        }
    }

    /// Selects the top `limit + 1` winners 100% in RAM over hot entries and
    /// cold stubs (including indexed attributes), serves cached cold winners
    /// from `ColdCache`, and batch-reads ONLY uncached winning cold Flows.
    /// Returns `None` only if a stub lacked interned names or a cold file was
    /// corrupt/unreadable.
    pub(super) fn scan_stub_topk_with<S: QuerySink>(
        &self,
        query: &Query,
        plan: &QueryPlan<'_>,
        bounds: (u64, u64),
        now: u64,
        sink: &mut S,
    ) -> Result<Option<S::Answer>, ServiceError> {
        let mut topk = BoundedTopK::<StubWinner<'_>>::new(query, &self.cursor_key, now)
            .map_err(|failure| ServiceError::Query(Box::new(failure)))?;
        let (mut scanned, mut saw_unranked) = (0_usize, false);
        let reverse = prefer_reverse_scan(query);
        visit_plan_keys(&plan.sets, bounds, plan.needs_dedup, reverse, |key| {
            self.visit_stub_topk_key(
                query,
                plan,
                key,
                &mut topk,
                (&mut scanned, &mut saw_unranked),
            );
        });
        if saw_unranked {
            return Ok(None);
        }
        let selected = topk.into_sorted_vec();
        let has_cache = !self.cold.cache.borrow().is_empty();
        let mut out = StubWinnersOut {
            projected: Vec::with_capacity(selected.len()),
            cold_locs: Vec::new(),
            cold_slots: Vec::new(),
        };
        for item in selected {
            self.resolve_stub_winner(has_cache, item, &mut out);
        }
        let need_sm = needs_state_meta(query);
        if !out.cold_locs.is_empty()
            && self.read_cold_winners(
                query,
                need_sm,
                (&out.cold_locs, &out.cold_slots),
                &mut out.projected,
                sink,
            ) != out.cold_locs.len()
        {
            return Ok(None);
        }
        sink.finish_stub_winners(query, out.projected, (&self.cursor_key, now), scanned)
            .map(Some)
    }

    fn visit_ranked_key<'a, S: QuerySink>(
        &'a self,
        query: &Query,
        plan: &QueryPlan<'_>,
        has_cache: bool,
        key: &'a Key,
        state: &mut RankedState<'a, S::TopKRow>,
        sink: &S,
    ) {
        match self.records.get_key(key) {
            Some(Placed::Hot(entry) | Placed::Warm(entry, _)) => {
                state.scanned = state.scanned.saturating_add(1);
                offer_hot_row(query, key, entry, &mut state.topk);
            }
            Some(Placed::Cold(stub)) => {
                let Some(srow) = self.stub_row(key, stub) else {
                    state.unranked_locs.push(stub.location());
                    return;
                };
                if !satisfies_stub(query, &srow) || !self.matches_extra_attrs(stub, plan) {
                    state.scanned = state.scanned.saturating_add(1);
                    return;
                }
                let prefix = OrderPrefix::of_stub(&srow, &query.order_by);
                if !state.topk.may_accept(&prefix, key.1.as_slice()) {
                    state.scanned = state.scanned.saturating_add(1);
                    return;
                }
                let loc = stub.location();
                if has_cache && let Some(cached) = self.cold.cache.borrow().get(&loc) {
                    state.scanned = state.scanned.saturating_add(1);
                    offer_projected_row(query, &entry_row_ref(key, &cached), &mut state.topk, sink);
                    return;
                }
                state
                    .cold_candidates
                    .push(ColdCandidate { prefix, loc, key });
            }
            None => {}
        }
    }

    fn drain_ranked_cold_candidates<S: QuerySink>(
        &self,
        query: &Query,
        need_sm: bool,
        state: &mut RankedState<'_, S::TopKRow>,
        sink: &S,
    ) {
        if state.topk.is_full() {
            let before = state.cold_candidates.len();
            state
                .cold_candidates
                .retain(|cand| state.topk.may_accept(&cand.prefix, cand.key.1.as_slice()));
            state.scanned = state
                .scanned
                .saturating_add(before.saturating_sub(state.cold_candidates.len()));
        }
        if state.cold_candidates.is_empty() {
            return;
        }
        state
            .cold_candidates
            .sort_unstable_by(|a, b| a.prefix.as_slice().cmp(b.prefix.as_slice()));
        let mut batch_target = query.limit.unwrap_or(1).saturating_add(1).clamp(64, 128);
        let mut batch: Vec<Location> = Vec::with_capacity(batch_target);
        for cand in &state.cold_candidates {
            if state.topk.exceeds_worst_prefix(&cand.prefix) {
                break;
            }
            if !state.topk.may_accept(&cand.prefix, cand.key.1.as_slice()) {
                state.scanned = state.scanned.saturating_add(1);
                continue;
            }
            batch.push(cand.loc);
            if batch.len() >= batch_target {
                self.flush_topk_cold(
                    query,
                    need_sm,
                    &batch,
                    &mut state.topk,
                    &mut state.scanned,
                    sink,
                );
                batch.clear();
                batch_target = batch_target.saturating_mul(2).min(COLD_SCAN_BATCH);
            }
        }
        self.flush_topk_cold(
            query,
            need_sm,
            &batch,
            &mut state.topk,
            &mut state.scanned,
            sink,
        );
    }

    /// Executes a non-native `ORDER BY` query whose sort keys live on in-RAM
    /// cold stubs (`is_stub_only_order`), evaluating hot sets first to tighten
    /// `topk` bounds, pruning beaten cold stubs in RAM, and reading surviving
    /// cold candidates in ascending `OrderPrefix` order with early exit.
    pub(super) fn scan_ranked_cold_topk_with<S: QuerySink>(
        &self,
        query: &Query,
        plan: &QueryPlan<'_>,
        bounds: (u64, u64),
        now: u64,
        sink: &S,
    ) -> Result<S::Answer, ServiceError> {
        let mut state = RankedState {
            topk: BoundedTopK::<TopKItem<'_, S::TopKRow>>::new(query, &self.cursor_key, now)
                .map_err(|failure| ServiceError::Query(Box::new(failure)))?,
            scanned: 0,
            cold_candidates: Vec::new(),
            unranked_locs: Vec::new(),
        };
        let has_cache = !self.cold.cache.borrow().is_empty();
        let need_sm = needs_state_meta(query);
        let reverse = prefer_reverse_scan(query);
        // Visit non-cold sets first so hot rows fill `topk` before cold stubs
        // are inspected, pruning beaten cold stubs without allocating candidates.
        let mut ordered_sets: Vec<&Members> = plan.sets.clone();
        ordered_sets.sort_by_key(|members| {
            usize::from(
                members.iter().next().is_some_and(|(_, key)| {
                    matches!(self.records.get_key(key), Some(Placed::Cold(_)))
                }),
            )
        });
        visit_plan_keys(&ordered_sets, bounds, plan.needs_dedup, reverse, |key| {
            self.visit_ranked_key(query, plan, has_cache, key, &mut state, sink);
        });
        if !state.unranked_locs.is_empty() {
            self.flush_topk_cold(
                query,
                need_sm,
                &state.unranked_locs,
                &mut state.topk,
                &mut state.scanned,
                sink,
            );
        }
        self.drain_ranked_cold_candidates(query, need_sm, &mut state, sink);
        sink.finish_topk(
            query,
            state.topk.into_sorted_vec(),
            (&self.cursor_key, now),
            state.scanned,
        )
    }
}
