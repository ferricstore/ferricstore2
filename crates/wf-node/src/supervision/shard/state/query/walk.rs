//! Native update-order `FLOW.QUERY` walk with monomorphized single-set
//! traversal, stub and secondary-attribute pre-filtering, in-place timestamp
//! deduplication for multi-value `IN (...)` drivers, and adaptive cold batches.

use std::iter::Peekable;
use std::ops::Range;
use std::sync::Arc;

use wf_application::commands::flow::query::eval::{
    NativeWalk, OrderPrefix, SmallSortKey, needs_state_meta, project_row, satisfies_row,
    satisfies_stub,
};
use wf_application::commands::flow::query::fql::Direction;
use wf_application::commands::flow::query::{Failure, Query};
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::Partition;
use wf_storage::cold::Location;

use super::super::super::image::project::scan_query_row_selective;
use super::super::attr_index::QueryPlan;
use super::super::catalog::Members;
use super::super::records::Placed;
use super::super::{Entry, Key, ShardState};
use super::entry_row_ref;

const MAX_COLD_WALK_BATCH: usize = 512;

type Ordered<'a> = Peekable<Box<dyn Iterator<Item = (&'a (u64, u64), &'a Key)> + 'a>>;

#[derive(Clone, Copy)]
struct WalkCtx<'a> {
    query: &'a Query,
    plan: &'a QueryPlan<'a>,
    has_cache: bool,
    need_state_meta: bool,
}

fn effective_bounds(start: Option<u64>, (lo, hi): (u64, u64), direction: Direction) -> (u64, u64) {
    match (direction, start) {
        (Direction::Asc, Some(time)) => (lo.max(time), hi),
        (Direction::Desc, Some(time)) => (lo, hi.min(time)),
        (_, None) => (lo, hi),
    }
}

fn ordered<'a>(
    members: &'a Members,
    start: Option<u64>,
    bounds: (u64, u64),
    direction: Direction,
) -> Ordered<'a> {
    let (eff_lo, eff_hi) = effective_bounds(start, bounds, direction);
    let range = (eff_lo, 0_u64)..=(eff_hi, u64::MAX);
    let walked: Box<dyn Iterator<Item = (&'a (u64, u64), &'a Key)> + 'a> = match (
        eff_lo > eff_hi,
        eff_lo == 0 && eff_hi == u64::MAX,
        direction,
    ) {
        (true, _, _) => Box::new(std::iter::empty()),
        (false, true, Direction::Asc) => Box::new(members.iter()),
        (false, true, Direction::Desc) => Box::new(members.iter().rev()),
        (false, false, Direction::Asc) => Box::new(members.range(range)),
        (false, false, Direction::Desc) => Box::new(members.range(range).rev()),
    };
    walked.peekable()
}

fn next_time(heads: &mut [Ordered<'_>], direction: Direction) -> Option<u64> {
    let times = heads
        .iter_mut()
        .filter_map(|head| head.peek().map(|((time, _), _)| *time));
    match direction {
        Direction::Asc => times.min(),
        Direction::Desc => times.max(),
    }
}

fn take_time<'a>(
    heads: &mut [Ordered<'a>],
    time: u64,
    needs_dedup: bool,
    pairs: &mut Vec<(u64, &'a Key)>,
    out: &mut Vec<&'a Key>,
) {
    out.clear();
    pairs.clear();
    for head in heads {
        while let Some((&(_, seq), key)) = head.next_if(|((updated, _), _)| *updated == time) {
            if needs_dedup {
                pairs.push((seq, key));
            } else {
                out.push(key);
            }
        }
    }
    if needs_dedup {
        if pairs.len() > 1 {
            pairs.sort_unstable_by_key(|&(seq, _)| seq);
            pairs.dedup_by_key(|&mut (seq, _)| seq);
        }
        out.extend(pairs.iter().map(|&(_, key)| key));
    }
}

enum WalkSlot<'a> {
    Hot(&'a Key),
    StubRejected,
    ColdCached(&'a Key, Arc<Entry>),
    ColdPending(usize),
}

enum ColdOutcome {
    Unreadable,
    Rejected,
    Matched(SmallSortKey, Term),
}

struct WalkChunk<'a> {
    groups: Vec<Range<usize>>,
    items: Vec<WalkSlot<'a>>,
    cold_locs: Vec<Location>,
    batch_target: usize,
}

impl WalkChunk<'_> {
    fn new(limit: usize) -> Self {
        Self {
            groups: Vec::new(),
            items: Vec::new(),
            cold_locs: Vec::new(),
            batch_target: limit.saturating_add(1).clamp(32, 128),
        }
    }

    fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    fn clear(&mut self) {
        self.groups.clear();
        self.items.clear();
        self.cold_locs.clear();
        self.batch_target = self.batch_target.saturating_mul(2).min(MAX_COLD_WALK_BATCH);
    }
}

fn eval_cold_walk_image(
    query: &Query,
    need_state_meta: bool,
    walk: &NativeWalk<'_>,
    bytes: &[u8],
) -> ColdOutcome {
    let Ok(row) = scan_query_row_selective(bytes, need_state_meta, true) else {
        return ColdOutcome::Unreadable;
    };
    if !satisfies_row(query, &row) {
        return ColdOutcome::Rejected;
    }
    let prefix = OrderPrefix::of_row(&row, &query.order_by);
    match walk.allows_after(&prefix, row.id) {
        Some(full) => ColdOutcome::Matched(full, project_row(&row, query.projection.as_deref())),
        None => ColdOutcome::Rejected,
    }
}

impl ShardState {
    /// Answers `query` in update order, merging catalog/index sets by update time.
    pub(super) fn walk_native(
        &self,
        query: &Query,
        partition: &Partition,
        direction: Direction,
        now: u64,
    ) -> Result<Term, Failure> {
        let mut walk = NativeWalk::new(query, self.cursor_key, now)?;
        let Some(bounds) = query.updated_at_range() else {
            return Ok(walk.finish());
        };
        let plan = self.query_plan(query, partition);
        let ctx = WalkCtx {
            query,
            plan: &plan,
            has_cache: !self.cold.cache.borrow().is_empty(),
            need_state_meta: needs_state_meta(query),
        };
        if let [single] = plan.sets.as_slice() {
            self.walk_single_set(&mut walk, ctx, single, bounds, direction);
            return Ok(walk.finish());
        }
        let mut heads: Vec<Ordered<'_>> = plan
            .sets
            .iter()
            .map(|&members| ordered(members, walk.start(), bounds, direction))
            .collect();
        let mut pairs: Vec<(u64, &Key)> = Vec::new();
        let mut keys_buf: Vec<&Key> = Vec::new();
        let mut chunk = WalkChunk::new(query.limit.unwrap_or(1));
        while let Some(time) = next_time(&mut heads, direction) {
            take_time(
                &mut heads,
                time,
                plan.needs_dedup,
                &mut pairs,
                &mut keys_buf,
            );
            if !self.process_time_group(&mut walk, ctx, &keys_buf, &mut chunk) {
                return Ok(walk.finish());
            }
        }
        if !chunk.is_empty() {
            let _ = self.flush_walk_chunk(&mut walk, ctx, &mut chunk);
        }
        Ok(walk.finish())
    }

    fn walk_single_set<'a>(
        &'a self,
        walk: &mut NativeWalk<'_>,
        ctx: WalkCtx<'a>,
        members: &'a Members,
        bounds: (u64, u64),
        direction: Direction,
    ) {
        let (eff_lo, eff_hi) = effective_bounds(walk.start(), bounds, direction);
        if eff_lo > eff_hi {
            return;
        }
        let full = eff_lo == 0 && eff_hi == u64::MAX;
        let range = (eff_lo, 0_u64)..=(eff_hi, u64::MAX);
        match (full, direction) {
            (true, Direction::Asc) => self.walk_iter(walk, ctx, members.iter()),
            (true, Direction::Desc) => self.walk_iter(walk, ctx, members.iter().rev()),
            (false, Direction::Asc) => self.walk_iter(walk, ctx, members.range(range)),
            (false, Direction::Desc) => self.walk_iter(walk, ctx, members.range(range).rev()),
        }
    }

    fn walk_iter<'a>(
        &'a self,
        walk: &mut NativeWalk<'_>,
        ctx: WalkCtx<'a>,
        iter: impl Iterator<Item = (&'a (u64, u64), &'a Key)>,
    ) {
        let mut keys_buf: Vec<&'a Key> = Vec::new();
        let mut chunk = WalkChunk::new(ctx.query.limit.unwrap_or(1));
        let mut current_time: Option<u64> = None;
        for (&(updated, _), key) in iter {
            let changed = current_time.is_some_and(|time| time != updated);
            if changed && !self.process_time_group(walk, ctx, &keys_buf, &mut chunk) {
                return;
            }
            if changed {
                keys_buf.clear();
            }
            current_time = Some(updated);
            keys_buf.push(key);
        }
        if !keys_buf.is_empty() && !self.process_time_group(walk, ctx, &keys_buf, &mut chunk) {
            return;
        }
        if !chunk.is_empty() {
            let _ = self.flush_walk_chunk(walk, ctx, &mut chunk);
        }
    }

    fn offer_hot_group(&self, walk: &mut NativeWalk<'_>, keys: &[&Key]) -> bool {
        for &key in keys {
            if let Some(entry) = self.hot(key) {
                walk.offer_row(&entry_row_ref(key, entry));
            }
        }
        walk.finish_time()
    }

    fn buffer_walk_key<'a>(&'a self, ctx: WalkCtx<'a>, key: &'a Key, chunk: &mut WalkChunk<'a>) {
        match self.records.get(key) {
            Some(Placed::Hot(_) | Placed::Warm(..)) => chunk.items.push(WalkSlot::Hot(key)),
            Some(Placed::Cold(stub)) => {
                let stub_rejected = self
                    .stub_row(key, stub)
                    .is_some_and(|srow| !satisfies_stub(ctx.query, &srow));
                if stub_rejected || !self.matches_extra_attrs(stub, ctx.plan) {
                    chunk.items.push(WalkSlot::StubRejected);
                    return;
                }
                let loc = stub.location();
                if ctx.has_cache
                    && let Some(cached) = self.cold.cache.borrow().get(&loc)
                {
                    chunk.items.push(WalkSlot::ColdCached(key, cached));
                } else {
                    let idx = chunk.cold_locs.len();
                    chunk.cold_locs.push(loc);
                    chunk.items.push(WalkSlot::ColdPending(idx));
                }
            }
            None => {}
        }
    }

    fn process_time_group<'a>(
        &'a self,
        walk: &mut NativeWalk<'_>,
        ctx: WalkCtx<'a>,
        keys: &[&'a Key],
        chunk: &mut WalkChunk<'a>,
    ) -> bool {
        if chunk.is_empty() && self.all_in_memory(keys) {
            return self.offer_hot_group(walk, keys);
        }
        let start = chunk.items.len();
        for &key in keys {
            self.buffer_walk_key(ctx, key, chunk);
        }
        chunk.groups.push(start..chunk.items.len());
        if chunk.cold_locs.len() >= chunk.batch_target {
            return self.flush_walk_chunk(walk, ctx, chunk);
        }
        true
    }

    fn all_in_memory(&self, keys: &[&Key]) -> bool {
        keys.iter()
            .all(|&key| !matches!(self.records.get(key), Some(Placed::Cold(_))))
    }

    fn replay_walk_slot(
        &self,
        walk: &mut NativeWalk<'_>,
        slot: &WalkSlot<'_>,
        outcomes: &mut [ColdOutcome],
    ) {
        match slot {
            WalkSlot::Hot(key) => {
                if let Some(entry) = self.hot(*key) {
                    walk.offer_row(&entry_row_ref(key, entry));
                }
            }
            WalkSlot::StubRejected => walk.count_rejected(),
            WalkSlot::ColdCached(key, cached) => walk.offer_row(&entry_row_ref(key, cached)),
            WalkSlot::ColdPending(idx) => {
                let outcome = outcomes
                    .get_mut(*idx)
                    .map_or(ColdOutcome::Unreadable, |item| {
                        std::mem::replace(item, ColdOutcome::Unreadable)
                    });
                match outcome {
                    ColdOutcome::Unreadable => {}
                    ColdOutcome::Rejected => walk.count_rejected(),
                    ColdOutcome::Matched(key, projected) => walk.offer_prepared(key, projected),
                }
            }
        }
    }

    fn read_walk_outcomes(
        &self,
        walk: &NativeWalk<'_>,
        ctx: WalkCtx<'_>,
        locs: &[Location],
    ) -> Vec<ColdOutcome> {
        let mut outcomes: Vec<ColdOutcome> =
            (0..locs.len()).map(|_| ColdOutcome::Unreadable).collect();
        if locs.is_empty() {
            return outcomes;
        }
        let mut reader = self.cold.reader.borrow_mut();
        reader.read_batch_best_effort(locs, |idx, bytes| {
            if let Some(slot) = outcomes.get_mut(idx) {
                *slot = eval_cold_walk_image(ctx.query, ctx.need_state_meta, walk, bytes);
            }
        });
        outcomes
    }

    fn flush_walk_chunk(
        &self,
        walk: &mut NativeWalk<'_>,
        ctx: WalkCtx<'_>,
        chunk: &mut WalkChunk<'_>,
    ) -> bool {
        let mut outcomes = self.read_walk_outcomes(walk, ctx, &chunk.cold_locs);
        let mut keep_going = true;
        for group in &chunk.groups {
            let Some(slots) = chunk.items.get(group.clone()) else {
                continue;
            };
            for slot in slots {
                self.replay_walk_slot(walk, slot, &mut outcomes);
            }
            if !walk.finish_time() {
                keep_going = false;
                break;
            }
        }
        chunk.clear();
        keep_going
    }
}
