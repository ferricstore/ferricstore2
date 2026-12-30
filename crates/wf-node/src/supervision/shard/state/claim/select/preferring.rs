//! Selection for a claim that prefers partitions or states (ADR-050, ADR-066):
//! by priority, then by window of due time, then by how the claim ranks the
//! partition and the state, then by due time and creation order.
//!
//! All Flows of a queue are in one state. The first `limit` of them in that
//! order are among the first `limit` of each preferred partition and the first
//! `limit` of all: any other has that many ahead of it. The index of preferred
//! partitions gives the former without walking past other partitions' backlog.

use wf_application::commands::queue::{ClaimFlows, Partition, Preference};

use super::super::super::records::SlotId;
use super::super::super::{QueueKey, ShardState};
use super::super::{Candidate, Due, Mode, Peeked};
use super::{next_due, take_due};

#[cfg(test)]
mod tests;

/// Most ranks a preference gives: one per partition and state it names, each
/// list with one more for the others, and `REST`.
const MAX_RANK_BUCKETS: usize = Preference::MAX_PAIRS
    .saturating_add(Preference::MAX_PARTITIONS)
    .saturating_add(Preference::MAX_STATES)
    .saturating_add(1);

/// Where a ranked Flow's slab slot comes from: already known (FIFO lane head or
/// unpreferred queue walk) or deferred to a lookup in `matched[index]` once the
/// winning `limit` Flows are chosen.
#[derive(Clone, Copy)]
enum Source {
    Slot(SlotId),
    Queue(usize),
}

/// A Flow of one priority a claim may take: when it fell due and its creation
/// sequence, its rank, and where to fetch its slab slot if chosen.
type Ranked = ((u64, u64), u8, Source);

/// The Flows a shard could give a claim that prefers something, all of the
/// first kind it has any of: due before expired (or expired first for ratio
/// batch reclaims), then by priority.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Ranking {
    /// Whether they are leased Flows whose lease expired.
    pub(crate) expired: bool,
    pub(crate) priority: u8,
    /// When each fell due, or its lease ended, and its rank, in no order. Capped at `limit` earliest due times per rank: a Flow the
    /// claim could take that is not here has as many better ones here as the
    /// claim may take.
    pub(crate) flows: Vec<(u64, u8)>,
}

/// What is asked of one selection.
#[derive(Clone, Copy)]
struct Wanted<'a> {
    now: u64,
    mode: Mode,
    limit: usize,
    request: &'a ClaimFlows,
    partitions: Option<&'a [Partition]>,
}

struct ModePeek {
    count: usize,
    top: Option<(u8, usize)>,
    earliest: Option<u64>,
    ranking: Option<Box<Ranking>>,
}

/// Index entry modes for a preferring claim, aligned with [`ShardState::claim`]:
/// expired leases first when reclaiming by ratio for a batch (`reclaim > 0 &&
/// limit > 1`), otherwise due Flows first.
fn ranking_modes(request: &ClaimFlows, limit: usize) -> &'static [Mode] {
    if request.running_only() {
        &[Mode::Expired]
    } else if request.reclaim.is_some_and(|ratio| ratio > 0) && limit > 1 {
        &[Mode::Expired, Mode::Due]
    } else if request.reclaim.is_some() {
        &[Mode::Due, Mode::Expired]
    } else {
        &[Mode::Due]
    }
}

fn resolve_slot(matched: &[(QueueKey, &Due)], slot: (u64, u64), source: Source) -> Option<SlotId> {
    match source {
        Source::Slot(slot_id) => Some(slot_id),
        Source::Queue(index) => matched.get(index)?.1.get(&slot).copied(),
    }
}

/// Caps `found` to at most `limit` earliest due times per rank: since `window(from, due)` is monotonic in `due`, the
/// `(limit + 1)`-th oldest Flow of the same rank can never enter the global
/// top `limit` for any `from`.
fn cap_ranking_flows(found: &[Ranked], limit: usize) -> Vec<(u64, u8)> {
    if limit == 0 {
        return Vec::new();
    }
    if found.len() <= limit {
        return found
            .iter()
            .map(|&((due, _), rank, _)| (due, rank))
            .collect();
    }
    let mut pairs: Vec<(u8, u64)> = found
        .iter()
        .map(|&((due, _), rank, _)| (rank, due))
        .collect();
    pairs.sort_unstable();
    let cap = pairs.len().min(limit.saturating_mul(MAX_RANK_BUCKETS));
    let mut capped = Vec::with_capacity(cap);
    let mut current_rank: Option<u8> = None;
    let mut kept = 0_usize;
    for (rank, due) in pairs {
        if current_rank != Some(rank) {
            current_rank = Some(rank);
            kept = 0;
        }
        if kept < limit {
            kept = kept.saturating_add(1);
            capped.push((due, rank));
        }
    }
    capped
}

impl ShardState {
    /// The rank and number of each preferred partition of `matched`'s type that
    /// has Flows here, computed once across all matched states. One the index
    /// lacks counts as the rest: its Flows then lose their preference, never
    /// their turn.
    fn ranks_for(
        &self,
        matched: &[(QueueKey, &Due)],
        prefer: &Preference,
        wanted: &Wanted<'_>,
    ) -> Vec<(u8, u32)> {
        let Some(&(queue, _)) = matched.first() else {
            return Vec::new();
        };
        let mut ranks: Vec<(u8, u32)> = Vec::with_capacity(prefer.partitions.len());
        let named = prefer.partitions.iter().take(Preference::MAX_PARTITIONS);
        for (partition, rank) in named.zip(0_u8..) {
            if let Some(part_id) = self.partitions.lookup(partition)
                && wanted.request.allows(wanted.partitions, partition)
                && self.preferred.tracks(queue.type_id, part_id)
                && ranks.iter().all(|&(_, held)| held != part_id)
            {
                ranks.push((rank, part_id));
            }
        }
        ranks
    }

    /// Adds the Flows of `queue` that may be among the first `limit`; `ranks`
    /// are those of the partitions. The state is the queue's; an expired lease,
    /// which is in `running`, has no rank by it.
    fn rank_queue(
        &self,
        (queue, due, index): (QueueKey, &Due, usize),
        (prefer, ranks): (&Preference, &[(u8, u32)]),
        wanted: &Wanted<'_>,
        out: &mut Vec<Ranked>,
    ) {
        let state = (wanted.mode == Mode::Due).then(|| self.names.name(queue.state_id));
        let state = state.flatten().and_then(|name| prefer.state_rank(name));
        let partition_of = |slot_id| {
            let part_id = self.records.slot(slot_id).map(|entry| entry.part_id);
            let mut ranks = ranks.iter();
            ranks.find_map(|&(rank, preferred)| (Some(preferred) == part_id).then_some(rank))
        };
        let Wanted {
            now,
            mode,
            limit,
            request,
            partitions,
        } = *wanted;
        if mode == Mode::Due
            && let Some(heads) = self.lane_heads(queue, now, request, partitions)
        {
            let ranked = |(slot, slot_id)| {
                let rank = prefer.rank(partition_of(slot_id), state);
                (slot, rank, Source::Slot(slot_id))
            };
            return out.extend(heads.into_iter().map(ranked));
        }
        for &(rank, part_id) in ranks {
            let times = self.preferred.times(queue, part_id).into_iter();
            let first = times.flat_map(|times| times.range(..=(now, u64::MAX)).take(limit));
            let rank = prefer.rank(Some(rank), state);
            out.extend(first.map(|(slot, ())| (*slot, rank, Source::Queue(index))));
        }
        if partitions.is_some_and(|listed| ranks.len() == listed.len()) {
            return;
        }
        let first = take_due(due, &self.records, now, request, partitions, limit);
        let rest = prefer.rank(None, state);
        out.extend(
            first
                .filter(|(_, slot_id)| partition_of(*slot_id).is_none())
                .map(|(slot, slot_id)| (slot, rest, Source::Slot(slot_id))),
        );
    }

    /// Ranked candidates across all matched states of a single `priority`.
    fn ranked_priority(
        &self,
        matched: &[(QueueKey, &Due)],
        ranks: (&Preference, &[(u8, u32)]),
        priority: u8,
        wanted: &Wanted<'_>,
    ) -> Vec<Ranked> {
        let mut found = Vec::new();
        for (index, &(queue, due)) in matched.iter().enumerate() {
            if queue.priority == priority {
                self.rank_queue((queue, due, index), ranks, wanted, &mut found);
            }
        }
        found
    }

    /// [`Self::candidates_into`] for a claim that prefers something.
    pub(super) fn preferring_into(
        &self,
        (now, limit): (u64, usize),
        (request, prefer): (&ClaimFlows, &Preference),
        mode: Mode,
        partitions: Option<&[Partition]>,
        out: &mut Vec<Candidate>,
    ) {
        if limit == 0 {
            return;
        }
        let matched: Vec<(QueueKey, &Due)> = self.matching(request, mode).collect();
        if matched.is_empty() {
            return;
        }
        let wanted = Wanted {
            now,
            mode,
            limit,
            request,
            partitions,
        };
        let ranks = self.ranks_for(&matched, prefer, &wanted);
        for priority in (0_u8..=2).rev() {
            let room = limit.saturating_sub(out.len());
            if room == 0 {
                return;
            }
            let mut found = self.ranked_priority(&matched, (prefer, &ranks), priority, &wanted);
            if found.is_empty() {
                continue;
            }
            let oldest = found.iter().map(|((due, _), _, _)| *due).min();
            let start = prefer.start(oldest.unwrap_or(now));
            found.sort_unstable_by_key(|(slot, rank, _)| {
                (prefer.window(start, slot.0), *rank, *slot)
            });
            found.truncate(room);
            out.extend(found.into_iter().filter_map(|(slot, _, source)| {
                resolve_slot(&matched, slot, source)
                    .and_then(|slot_id| self.candidate_of(slot_id, priority))
            }));
        }
    }

    /// Peeks one `mode` in a single pass, computing count, `top`, earliest
    /// future due time, and capped [`Ranking`] without `due.get()` lookups.
    fn peek_mode(&self, prefer: &Preference, wanted: Wanted<'_>, need_ranking: bool) -> ModePeek {
        let matched: Vec<(QueueKey, &Due)> = self.matching(wanted.request, wanted.mode).collect();
        let earliest = matched
            .iter()
            .filter_map(|&(_, due)| {
                next_due(
                    due,
                    &self.records,
                    wanted.now,
                    wanted.request,
                    wanted.partitions,
                )
            })
            .min();
        if matched.is_empty() || wanted.limit == 0 {
            return ModePeek {
                count: 0,
                top: None,
                earliest,
                ranking: None,
            };
        }
        let ranks = self.ranks_for(&matched, prefer, &wanted);
        let mut count = 0_usize;
        let mut top = None;
        let mut ranking = None;
        for priority in (0_u8..=2).rev() {
            let found = self.ranked_priority(&matched, (prefer, &ranks), priority, &wanted);
            if found.is_empty() {
                continue;
            }
            if need_ranking && ranking.is_none() {
                ranking = Some(Box::new(Ranking {
                    expired: wanted.mode == Mode::Expired,
                    priority,
                    flows: cap_ranking_flows(&found, wanted.limit),
                }));
            }
            let taken = found.len().min(wanted.limit.saturating_sub(count));
            if wanted.mode == Mode::Due && top.is_none() {
                top = Some((priority, taken));
            }
            count = count.saturating_add(taken);
            if count >= wanted.limit {
                break;
            }
        }
        ModePeek {
            count,
            top,
            earliest,
            ranking,
        }
    }

    /// Unified [`ShardState::peek`] for a claim that prefers something: scans
    /// each mode once to compute `available`, `top`, `wait_ms`, and `ranking`.
    pub(in super::super) fn peek_preferring(
        &self,
        now: u64,
        request: &ClaimFlows,
        prefer: &Preference,
        limit: usize,
        partitions: Option<&[Partition]>,
    ) -> Peeked {
        let mut available = 0_usize;
        let mut next: Option<u64> = None;
        let mut top = None;
        let mut ranking: Option<Box<Ranking>> = None;
        for &mode in ranking_modes(request, limit) {
            let wanted = Wanted {
                now,
                mode,
                limit,
                request,
                partitions,
            };
            let peeked = self.peek_mode(prefer, wanted, ranking.is_none());
            available = available.saturating_add(peeked.count);
            if mode == Mode::Due {
                top = peeked.top;
            }
            if ranking.is_none() {
                ranking = peeked.ranking;
            }
            next = match (next, peeked.earliest) {
                (Some(earlier), Some(at)) => Some(earlier.min(at)),
                (earlier, at) => earlier.or(at),
            };
        }
        Peeked {
            available: available.min(limit),
            wait_ms: next.map(|at| at.saturating_sub(now)),
            top,
            ranking,
        }
    }
}
