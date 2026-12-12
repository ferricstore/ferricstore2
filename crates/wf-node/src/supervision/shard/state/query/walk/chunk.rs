//! Chunk buffering, multi-set timestamp merge, and cold-image evaluation
//! helpers for [`super`]'s native update-order `FLOW.QUERY` walk.

use std::iter::Peekable;
use std::ops::Range;
use std::sync::Arc;

use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::query::eval::{
    NativeWalk, OrderPrefix, RowRef, SmallSortKey, satisfies_row,
};
use wf_application::commands::flow::query::fql::Direction;
use wf_storage::cold::Location;

use super::super::super::super::image::project::scan_query_row_selective;
use super::super::super::catalog::Members;
use super::super::super::{Entry, Key};

pub(super) const MAX_COLD_WALK_BATCH: usize = 512;
const MAX_BUFFERED_SLOTS: usize = MAX_COLD_WALK_BATCH * 2;
const MAX_BUFFERED_GROUPS: usize = MAX_COLD_WALK_BATCH * 2;

pub(super) type Ordered<'a> = Peekable<Box<dyn Iterator<Item = (&'a (u64, u64), &'a Key)> + 'a>>;

pub(super) fn effective_bounds(
    start: Option<u64>,
    (lo, hi): (u64, u64),
    direction: Direction,
) -> (u64, u64) {
    match (direction, start) {
        (Direction::Asc, Some(time)) => (lo.max(time), hi),
        (Direction::Desc, Some(time)) => (lo, hi.min(time)),
        (_, None) => (lo, hi),
    }
}

pub(super) fn ordered<'a>(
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

pub(super) fn next_time(heads: &mut [Ordered<'_>], direction: Direction) -> Option<u64> {
    let times = heads
        .iter_mut()
        .filter_map(|head| head.peek().map(|((time, _), _)| *time));
    match direction {
        Direction::Asc => times.min(),
        Direction::Desc => times.max(),
    }
}

pub(super) fn take_time<'a>(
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

pub(super) enum WalkSlot<'a> {
    Hot(&'a Key, &'a Entry),
    ColdCached(&'a Key, Arc<Entry>),
    ColdPending(usize),
}

pub(super) struct WalkGroup {
    pub(super) range: Range<usize>,
    pub(super) rejected: u32,
}

pub(super) enum ColdOutcome<R> {
    Unreadable,
    Rejected,
    Matched(SmallSortKey, R),
}

pub(super) struct WalkChunk<'a> {
    pub(super) groups: Vec<WalkGroup>,
    pub(super) items: Vec<WalkSlot<'a>>,
    pub(super) cold_locs: Vec<Location>,
    pub(super) batch_target: usize,
}

impl WalkChunk<'_> {
    pub(super) fn new(limit: usize, all_in_ram: bool) -> Self {
        let wanted = limit.saturating_add(1);
        // When every predicate is already verified in RAM (stub + indexed
        // attrs), every surviving cold Flow is guaranteed to match, so reading
        // `limit + 1` avoids throwing away extra disk reads on small pages.
        let batch_target = if all_in_ram {
            wanted.min(MAX_COLD_WALK_BATCH)
        } else {
            wanted.clamp(32, 128)
        };
        Self {
            groups: Vec::new(),
            items: Vec::new(),
            cold_locs: Vec::new(),
            batch_target,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    pub(super) fn should_flush(&self) -> bool {
        self.cold_locs.len() >= self.batch_target
            || self.items.len() >= MAX_BUFFERED_SLOTS
            || self.groups.len() >= MAX_BUFFERED_GROUPS
    }

    pub(super) fn clear(&mut self) {
        self.groups.clear();
        self.items.clear();
        self.cold_locs.clear();
        self.batch_target = self.batch_target.saturating_mul(2).min(MAX_COLD_WALK_BATCH);
    }
}

pub(super) fn eval_cold_walk_image<R>(
    query: &Query,
    need_state_meta: bool,
    walk: &NativeWalk<'_, R>,
    bytes: &[u8],
    project: impl FnOnce(&RowRef<'_>) -> Option<R>,
) -> ColdOutcome<R> {
    let Ok(row) = scan_query_row_selective(bytes, need_state_meta, true) else {
        return ColdOutcome::Unreadable;
    };
    if !satisfies_row(query, &row) {
        return ColdOutcome::Rejected;
    }
    let prefix = OrderPrefix::of_row(&row, &query.order_by);
    match walk.allows_after(&prefix, row.id) {
        Some(full) => match project(&row) {
            Some(projected) => ColdOutcome::Matched(full, projected),
            None => ColdOutcome::Unreadable,
        },
        None => ColdOutcome::Rejected,
    }
}
