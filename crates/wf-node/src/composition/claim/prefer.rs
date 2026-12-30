//! How a claim that prefers partitions or states is split over shards (ADR-050,
//! ADR-066).
//!
//! Each shard says when the Flows it could give fell due and how the claim
//! ranks them. Ordered together, with one start for the windows,
//! the first ones are what one queue of all Flows would give; each shard is
//! asked for as many as it has among them, and told that start, so it takes
//! just those.

use std::cmp::Reverse;
use std::sync::Arc;

use wf_application::commands::queue::ClaimFlows;

use crate::supervision::shard::state::{Peeked, Ranking};

#[cfg(test)]
mod tests;

/// Tells the shards of `request`'s next round when its windows start; `None`
/// lets each start at its own oldest Flow.
pub(super) fn start_windows(request: &mut Arc<ClaimFlows>, from_ms: Option<u64>) {
    if request
        .prefer
        .as_ref()
        .is_some_and(|prefer| prefer.from_ms != from_ms)
        && let Some(prefer) = Arc::make_mut(request).prefer.as_mut()
    {
        prefer.from_ms = from_ms;
    }
}

/// Shares `remaining` over the shards that peeked by what `request` prefers,
/// and has it start its windows at the oldest Flow of them all; `None` when it
/// prefers nothing.
pub(super) fn shares(
    request: &mut Arc<ClaimFlows>,
    remaining: usize,
    parts: &[(usize, usize, Peeked)],
) -> Option<Vec<(usize, usize)>> {
    let prefer = request.prefer.as_deref()?;
    let reclaim_first =
        !request.running_only() && request.reclaim.is_some_and(|ratio| ratio > 0) && remaining > 1;
    let best = parts
        .iter()
        .filter_map(|(_, _, peeked)| {
            peeked
                .ranking
                .as_deref()
                .map(|held| first(held, reclaim_first))
        })
        .min()?;
    let mut flows: Vec<(u64, u8, usize)> = parts
        .iter()
        .flat_map(|(index, _, peeked)| {
            let index = *index;
            peeked
                .ranking
                .as_deref()
                .filter(|held| first(held, reclaim_first) == best)
                .into_iter()
                .flat_map(|ranking| ranking.flows.iter())
                .map(move |&(due, rank)| (due, rank, index))
        })
        .collect();
    let from = flows.iter().map(|(due, _, _)| *due).min()?;
    flows.sort_unstable_by_key(|&(due, rank, index)| (prefer.window(from, due), rank, due, index));
    let mut shares: Vec<(usize, usize)> = Vec::with_capacity(parts.len());
    for &(_, _, index) in flows.iter().take(remaining) {
        match shares.iter_mut().find(|(held, _)| *held == index) {
            Some((_, share)) => *share = share.saturating_add(1),
            None => shares.push((index, 1)),
        }
    }
    start_windows(request, Some(from));
    Some(shares)
}

/// What a claim takes first: expired leases before due Flows when reclaiming
/// by ratio for a batch, otherwise due Flows before expired leases; then those
/// of the highest priority.
const fn first(ranking: &Ranking, reclaim_first: bool) -> (bool, Reverse<u8>) {
    (ranking.expired != reclaim_first, Reverse(ranking.priority))
}
