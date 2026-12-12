//! Native update-order `FLOW.QUERY` walk with monomorphized single-set
//! traversal, inline hot/cached/stub-rejected evaluation preserving O(limit)
//! early exit, in-place timestamp deduplication for multi-value `IN (...)`
//! drivers, and bounded adaptive cold batches.

mod chunk;

use wf_application::commands::flow::query::eval::{NativeWalk, needs_state_meta, satisfies_stub};
use wf_application::commands::flow::query::fql::Direction;
use wf_application::commands::flow::query::{Failure, Query};
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::Partition;
use wf_storage::cold::Location;

use super::super::attr_index::QueryPlan;
use super::super::catalog::Members;
use super::super::cold::Stub;
use super::super::records::Placed;
use super::super::{Key, ShardState};
use super::entry_row_ref;
use chunk::{
    ColdOutcome, Ordered, WalkChunk, WalkGroup, WalkSlot, effective_bounds, eval_cold_walk_image,
    next_time, ordered, take_time,
};

#[derive(Clone, Copy)]
struct WalkCtx<'a> {
    query: &'a Query,
    plan: &'a QueryPlan<'a>,
    has_cache: bool,
    need_state_meta: bool,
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
        let mut chunk = WalkChunk::new(query.limit.unwrap_or(1), plan.all_predicates_in_ram);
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
        let mut chunk =
            WalkChunk::new(ctx.query.limit.unwrap_or(1), ctx.plan.all_predicates_in_ram);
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

    fn stub_rejected(&self, ctx: WalkCtx<'_>, key: &Key, stub: &Stub) -> bool {
        self.stub_row(key, stub)
            .is_some_and(|srow| !satisfies_stub(ctx.query, &srow))
            || !self.matches_extra_attrs(stub, ctx.plan)
    }

    fn try_inline_cold(
        &self,
        walk: &mut NativeWalk<'_>,
        ctx: WalkCtx<'_>,
        key: &Key,
        stub: &Stub,
    ) -> Option<Location> {
        if self.stub_rejected(ctx, key, stub) {
            walk.count_rejected();
            return None;
        }
        let loc = stub.location();
        if ctx.has_cache
            && let Some(cached) = self.cold.cache.borrow().get(&loc)
        {
            walk.offer_row(&entry_row_ref(key, &cached));
            return None;
        }
        Some(loc)
    }

    fn buffer_walk_key<'a>(
        &'a self,
        ctx: WalkCtx<'a>,
        key: &'a Key,
        chunk: &mut WalkChunk<'a>,
        rejected: &mut u32,
    ) {
        match self.records.get_key(key) {
            Some(Placed::Hot(entry) | Placed::Warm(entry, _)) => {
                chunk.items.push(WalkSlot::Hot(key, entry));
            }
            Some(Placed::Cold(stub)) => {
                if self.stub_rejected(ctx, key, stub) {
                    *rejected = rejected.saturating_add(1);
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

    fn spill_inline_cold<'a>(
        &'a self,
        walk: &mut NativeWalk<'_>,
        ctx: WalkCtx<'a>,
        loc: Location,
        rest: &[&'a Key],
        chunk: &mut WalkChunk<'a>,
    ) -> bool {
        let start = chunk.items.len();
        let loc_idx = chunk.cold_locs.len();
        chunk.cold_locs.push(loc);
        chunk.items.push(WalkSlot::ColdPending(loc_idx));
        let mut rejected = 0_u32;
        for &key in rest {
            self.buffer_walk_key(ctx, key, chunk, &mut rejected);
        }
        chunk.groups.push(WalkGroup {
            range: start..chunk.items.len(),
            rejected,
        });
        if chunk.should_flush() {
            return self.flush_walk_chunk(walk, ctx, chunk);
        }
        true
    }

    fn try_inline_key(
        &self,
        walk: &mut NativeWalk<'_>,
        ctx: WalkCtx<'_>,
        key: &Key,
    ) -> Option<Location> {
        match self.records.get_key(key)? {
            Placed::Hot(entry) | Placed::Warm(entry, _) => {
                walk.offer_row(&entry_row_ref(key, entry));
                None
            }
            Placed::Cold(stub) => self.try_inline_cold(walk, ctx, key, stub),
        }
    }

    fn process_inline_group<'a>(
        &'a self,
        walk: &mut NativeWalk<'_>,
        ctx: WalkCtx<'a>,
        keys: &[&'a Key],
        chunk: &mut WalkChunk<'a>,
    ) -> bool {
        for (idx, &key) in keys.iter().enumerate() {
            if let Some(loc) = self.try_inline_key(walk, ctx, key) {
                let rest = keys.get(idx.saturating_add(1)..).unwrap_or_default();
                return self.spill_inline_cold(walk, ctx, loc, rest, chunk);
            }
        }
        walk.finish_time()
    }

    fn process_time_group<'a>(
        &'a self,
        walk: &mut NativeWalk<'_>,
        ctx: WalkCtx<'a>,
        keys: &[&'a Key],
        chunk: &mut WalkChunk<'a>,
    ) -> bool {
        if chunk.is_empty() {
            return self.process_inline_group(walk, ctx, keys, chunk);
        }
        let start = chunk.items.len();
        let mut rejected = 0_u32;
        for &key in keys {
            self.buffer_walk_key(ctx, key, chunk, &mut rejected);
        }
        chunk.groups.push(WalkGroup {
            range: start..chunk.items.len(),
            rejected,
        });
        if chunk.should_flush() {
            return self.flush_walk_chunk(walk, ctx, chunk);
        }
        true
    }

    fn replay_walk_slot(
        walk: &mut NativeWalk<'_>,
        slot: &WalkSlot<'_>,
        outcomes: &mut [ColdOutcome],
    ) {
        match slot {
            WalkSlot::Hot(key, entry) => walk.offer_row(&entry_row_ref(key, entry)),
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

    fn replay_walk_group(
        walk: &mut NativeWalk<'_>,
        group: &WalkGroup,
        items: &[WalkSlot<'_>],
        outcomes: &mut [ColdOutcome],
    ) -> bool {
        if group.rejected > 0 {
            walk.count_rejected_many(usize::try_from(group.rejected).unwrap_or(usize::MAX));
        }
        for slot in items.get(group.range.clone()).unwrap_or_default() {
            Self::replay_walk_slot(walk, slot, outcomes);
        }
        walk.finish_time()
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
        #[cfg(test)]
        self.cold.note_disk_reads(locs.len());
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
            if !Self::replay_walk_group(walk, group, &chunk.items, &mut outcomes) {
                keep_going = false;
                break;
            }
        }
        chunk.clear();
        keep_going
    }
}
