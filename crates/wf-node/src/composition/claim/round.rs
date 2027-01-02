//! Shared multi-shard gather state and a zero-alloc set of shards for
//! claim rounds.

use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use wf_application::commands::queue::{
    ClaimFlows, ClaimedFlow, PackedClaimedFlows, Partition, ServiceError,
};

use crate::supervision::shard::state::Peeked;
use crate::supervision::waiters::Woken;

use super::super::router::{Router, peek_shares};
use super::{Blocking, prefer};

/// Blocking deadline helper shared between unpacked, packed, and fused claims.
pub(crate) fn blocking_from_ms(block_ms: Option<u64>) -> Blocking {
    match block_ms {
        None => Blocking::No,
        Some(0) => Blocking::Forever,
        Some(ms) => Instant::now()
            .checked_add(Duration::from_millis(ms))
            .map_or(Blocking::Forever, Blocking::Until),
    }
}

/// Some of a node's shards: zero heap allocations for nodes with `<= 64`
/// shards, with `Vec<bool>` overflow above.
#[derive(Default)]
pub(super) struct ShardSet {
    low: u64,
    high: Vec<bool>,
}

impl ShardSet {
    /// None of `shards` shards.
    pub(super) fn none_of(shards: usize) -> Self {
        Self {
            low: 0,
            high: vec![false; shards.saturating_sub(64)],
        }
    }

    pub(super) fn mark(&mut self, index: usize) {
        self.set(index, true);
    }

    /// Has `index` be one of them, or not.
    fn set(&mut self, index: usize, held: bool) {
        if let Some(bit) = 1_u64.checked_shl(u32::try_from(index).unwrap_or(u32::MAX)) {
            self.low = if held {
                self.low | bit
            } else {
                self.low & !bit
            };
        } else if let Some(slot) = self.high.get_mut(index.saturating_sub(64)) {
            *slot = held;
        }
    }

    pub(super) fn has(&self, index: usize) -> bool {
        if let Some(bit) = 1_u64.checked_shl(u32::try_from(index).unwrap_or(u32::MAX)) {
            (self.low & bit) != 0
        } else {
            self.high
                .get(index.saturating_sub(64))
                .copied()
                .unwrap_or(true)
        }
    }
}

/// Which of the shards that hold Flows of its type a claim asks what it could
/// take now: those not `exhausted`. One that `waits` when it finds nothing
/// also asks each that has not told (`timed`) when its next Flow falls due.
pub(super) fn to_ask(
    holders: Vec<(usize, u64)>,
    (exhausted, timed): (&ShardSet, &ShardSet),
    waits: bool,
) -> Vec<usize> {
    let asked = |index: &usize| !exhausted.has(*index) || (waits && !timed.has(*index));
    holders
        .into_iter()
        .map(|(index, _)| index)
        .filter(asked)
        .collect()
}

/// The shards that may hold Flows a claim can take, now that it has read the
/// arrival epoch of its type: those it was `told` of before. When it was told of
/// none it asks again. A Flow may have come between the two, which changed the
/// epoch before the claim read it, and nobody would wake the claim for it.
pub(super) fn holders(
    router: &Router,
    (request, partitions): (&ClaimFlows, Option<&[Partition]>),
    told: Option<Vec<(usize, u64)>>,
) -> Vec<(usize, u64)> {
    told.filter(|holders| !holders.is_empty())
        .unwrap_or_else(|| router.holders(request, partitions))
}

/// Notes what the shards that peeked told a claim, for [`to_ask`]. One with
/// nothing now is exhausted. One with some is not, also if it gave nothing
/// before: a Flow fell due since, and the claim may yet lose that of another.
pub(super) fn told(parts: &[Part<Peeked>], (exhausted, timed): (&mut ShardSet, &mut ShardSet)) {
    for (index, _, peeked) in parts {
        timed.mark(*index);
        exhausted.set(*index, peeked.available == 0);
    }
}

/// A shard index, the share it was asked for, and its answer.
pub(super) type Part<T> = (usize, usize, T);

/// Parts of one round; the last part continues the claim.
pub(super) struct Round<R, T> {
    remaining: usize,
    parts: Vec<Part<T>>,
    run: Option<Box<R>>,
}

pub(super) type Gather<R, T> = Arc<Mutex<Round<R, T>>>;

pub(super) fn gather<R, T>(run: Box<R>, parts: usize) -> Gather<R, T> {
    Arc::new(Mutex::new(Round {
        remaining: parts,
        parts: Vec::with_capacity(parts),
        run: Some(run),
    }))
}

/// Records one part; returns the run and every part once all have arrived.
pub(super) fn arrive<R, T>(round: &Gather<R, T>, part: Part<T>) -> Option<(Box<R>, Vec<Part<T>>)> {
    let mut round = round.lock().unwrap_or_else(PoisonError::into_inner);
    round.parts.push(part);
    round.remaining = round.remaining.saturating_sub(1);
    if round.remaining > 0 {
        return None;
    }
    let run = round.run.take()?;
    Some((run, std::mem::take(&mut round.parts)))
}

/// What a claim answers once its rounds are over, `claimed` (any `taken`)
/// after `failure`, if a round failed, and `unknown` if one may have
/// claimed Flows it could not name (ADR-013; ADR-045 step 8). A refusal
/// ran nothing, so the failure fails the claim only when nothing was
/// taken: durable claims are never hidden. A round its shard could not
/// make durable (`Unavailable`) may have claimed Flows that no answer
/// names, so the claim's outcome is unknown however many others took.
pub(super) fn answer<T>(
    claimed: T,
    taken: bool,
    failure: Option<ServiceError>,
    unknown: bool,
) -> Result<T, ServiceError> {
    match failure {
        _ if unknown => Err(ServiceError::Unavailable),
        Some(error) if !taken => Err(error),
        _ => Ok(claimed),
    }
}

/// The partition, state and priority of each claimed Flow, for
/// [`Woken::left_by`]. One taken over from another worker was `running`.
pub(crate) fn named(claimed: &[ClaimedFlow]) -> impl Iterator<Item = (&[u8], &[u8], u8)> {
    claimed.iter().map(|flow| {
        (
            flow.partition.as_slice(),
            if flow.reclaimed {
                b"running"
            } else {
                flow.run_state.as_slice()
            },
            flow.priority,
        )
    })
}

/// [`named`] for a packed answer.
pub(crate) fn packed_named(
    claimed: &PackedClaimedFlows,
) -> impl Iterator<Item = (&[u8], &[u8], u8)> {
    claimed.items.iter().map(|item| {
        (
            claimed.item_partition(item),
            if item.reclaimed {
                b"running"
            } else {
                claimed.item_run_state(item)
            },
            item.priority,
        )
    })
}

/// Wakes the next waiter for the arrival a claim that ends was `woken` for, when
/// it leaves that Flow to others (ADR-013). One that `failed` with nothing
/// does not: what refused it would refuse them all, and its worker comes back.
pub(super) fn pass_on<'a>(
    router: &Weak<Router>,
    woken: Option<&Woken>,
    failed: bool,
    taken: impl Iterator<Item = (&'a [u8], &'a [u8], u8)>,
) {
    if let Some(woken) = woken
        && !failed
        && let Some(router) = router.upgrade()
        && router.waiters.left(woken, taken)
    {
        router.waiters.pass_on(&woken.arrival);
    }
}

/// The next round of `request`: how many of the `remaining` Flows each shard
/// that peeked is asked for, by what the claim prefers or else by `counts`.
pub(super) fn next_shares(
    request: &mut Arc<ClaimFlows>,
    remaining: usize,
    counts: &[(usize, u64)],
    parts: &[(usize, usize, Peeked)],
    turn: usize,
) -> Vec<(usize, usize)> {
    prefer::shares(request, remaining, parts)
        .unwrap_or_else(|| peek_shares(remaining, counts, turn))
}

/// The shards whose claimable due Flows reach the highest priority any
/// has, with how many each holds at it (audit gap G30); `None` when no
/// shard has due Flows, and expired leases are shared by count.
fn top_counts(parts: &[(usize, usize, Peeked)]) -> Option<Vec<(usize, u64)>> {
    let best = parts
        .iter()
        .filter_map(|(_, _, peeked)| peeked.top)
        .map(|(priority, _)| priority)
        .max()?;
    Some(
        parts
            .iter()
            .filter_map(|(index, _, peeked)| match peeked.top {
                Some((priority, count)) if priority == best => {
                    Some((*index, u64::try_from(count).ok()?))
                }
                _ => None,
            })
            .collect(),
    )
}

/// The sooner of `due` and when the next Flow of the shards that peeked falls
/// due. A later look asks only the shards that may have Flows now.
pub(super) fn soonest(
    due: Option<Instant>,
    parts: &[(usize, usize, Peeked)],
    now: Instant,
) -> Option<Instant> {
    let next = parts
        .iter()
        .filter_map(|(_, _, peeked)| peeked.wait_ms)
        .min();
    let next = next.and_then(|ms| now.checked_add(Duration::from_millis(ms)));
    due.into_iter().chain(next).min()
}

/// What the shards that peeked can claim now, by which the rest of the claim
/// is split: their due Flows of the highest priority any has, or everything
/// claimable when none has due Flows or the claim takes only expired leases.
pub(super) fn claimable(
    request: &ClaimFlows,
    parts: &[(usize, usize, Peeked)],
) -> Vec<(usize, u64)> {
    let top = (!request.running_only())
        .then(|| top_counts(parts))
        .flatten();
    top.unwrap_or_else(|| {
        parts
            .iter()
            .filter(|(_, _, peeked)| peeked.available > 0)
            .filter_map(|(index, _, peeked)| Some((*index, u64::try_from(peeked.available).ok()?)))
            .collect()
    })
}
