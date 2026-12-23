//! Selection for a claim that prefers partitions (ADR-050): by priority, then
//! by window of due time, then by how the claim ranks the partition, then by
//! due time and creation order.
//!
//! The first `limit` Flows in that order are among the first `limit` of each
//! preferred partition and the first `limit` of all: any other Flow has that
//! many ahead of it. The index of preferred partitions gives the former
//! without walking past other partitions' backlog.

use std::cmp::Reverse;

use wf_application::commands::queue::{ClaimFlows, Partition, Preference};

use super::super::super::records::SlotId;
use super::super::super::{QueueKey, ShardState};
use super::super::{Candidate, Due, Mode};
use super::{modes, take_due};

#[cfg(test)]
mod tests;

/// The rank of every partition the claim does not prefer: after all others.
const REST: u8 = u8::MAX;

/// A Flow of one priority a claim may take: when it fell due and its creation
/// sequence, its partition's rank, and its slot.
type Ranked = ((u64, u64), u8, SlotId);

/// The Flows a shard could give a claim that prefers partitions, all of the
/// first kind it has any of: due before expired, then by priority.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Ranking {
    /// Whether they are leased Flows whose lease expired.
    pub(crate) expired: bool,
    pub(crate) priority: u8,
    /// When each fell due, or its lease ended, and its partition's rank, in
    /// no order. A Flow the claim could take that is not here has as many
    /// better ones here as the claim may take.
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

impl ShardState {
    /// The rank and number of each preferred partition of `queue`'s type that
    /// has Flows here, each once. One the index lacks counts as the rest: its
    /// Flows then lose their preference, never their turn.
    fn ranks(&self, queue: QueueKey, prefer: &Preference, wanted: &Wanted<'_>) -> Vec<(u8, u32)> {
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

    /// Adds the Flows of `queue` that may be among the first `limit`.
    fn rank_queue(
        &self,
        (queue, due): (QueueKey, &Due),
        ranks: &[(u8, u32)],
        wanted: &Wanted<'_>,
        out: &mut Vec<Ranked>,
    ) {
        let rank_at = |slot_id| {
            let part_id = self.records.slot(slot_id).map(|entry| entry.part_id);
            ranks
                .iter()
                .find(|(_, preferred)| Some(*preferred) == part_id)
                .map_or(REST, |(rank, _)| *rank)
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
            let ranked = |(slot, slot_id)| (slot, rank_at(slot_id), slot_id);
            return out.extend(heads.into_iter().map(ranked));
        }
        for &(rank, part_id) in ranks {
            let times = self.preferred.times(queue, part_id).into_iter();
            let first = times.flat_map(|times| times.range(..=(now, u64::MAX)).take(limit));
            out.extend(first.filter_map(|(slot, ())| Some((*slot, rank, *due.get(slot)?))));
        }
        let first = take_due(due, &self.records, now, request, partitions, limit);
        out.extend(
            first
                .map(|(slot, slot_id)| (slot, rank_at(slot_id), slot_id))
                .filter(|(_, rank, _)| *rank == REST),
        );
    }

    /// The Flows of each priority the claim may take, highest priority first.
    fn ranked<'a>(
        &'a self,
        prefer: &'a Preference,
        wanted: Wanted<'a>,
    ) -> impl Iterator<Item = (u8, Vec<Ranked>)> + 'a {
        let mut matched: Vec<(QueueKey, &Due)> =
            self.matching(wanted.request, wanted.mode).collect();
        matched.sort_unstable_by_key(|(queue, _)| Reverse(queue.priority));
        (0_u8..=2).rev().filter_map(move |priority| {
            let mut found = Vec::new();
            for &(queue, due) in matched
                .iter()
                .filter(|(queue, _)| queue.priority == priority)
            {
                let ranks = self.ranks(queue, prefer, &wanted);
                self.rank_queue((queue, due), &ranks, &wanted, &mut found);
            }
            (!found.is_empty()).then_some((priority, found))
        })
    }

    /// [`Self::candidates_into`] for a claim that prefers partitions.
    pub(super) fn preferring_into(
        &self,
        (now, limit): (u64, usize),
        (request, prefer): (&ClaimFlows, &Preference),
        mode: Mode,
        partitions: Option<&[Partition]>,
        out: &mut Vec<Candidate>,
    ) {
        let wanted = Wanted {
            now,
            mode,
            limit,
            request,
            partitions,
        };
        for (priority, mut found) in self.ranked(prefer, wanted) {
            let room = limit.saturating_sub(out.len());
            if room == 0 {
                return;
            }
            let oldest = found.iter().map(|((due, _), _, _)| *due).min();
            let start = prefer.start(oldest.unwrap_or(now));
            found.sort_unstable_by_key(|(slot, rank, _)| {
                (prefer.window(start, slot.0), *rank, *slot)
            });
            found.truncate(room);
            out.extend(
                found
                    .into_iter()
                    .filter_map(|(_, _, slot_id)| self.candidate_of(slot_id, priority)),
            );
        }
    }

    /// What this shard could give `request`, when it prefers partitions.
    pub(in super::super) fn ranking(
        &self,
        now: u64,
        request: &ClaimFlows,
        limit: usize,
        partitions: Option<&[Partition]>,
    ) -> Option<Box<Ranking>> {
        let prefer = request.prefer.as_deref()?;
        modes(request).iter().find_map(|&mode| {
            let wanted = Wanted {
                now,
                mode,
                limit,
                request,
                partitions,
            };
            let (priority, found) = self.ranked(prefer, wanted).next()?;
            Some(Box::new(Ranking {
                expired: mode == Mode::Expired,
                priority,
                flows: found
                    .into_iter()
                    .map(|((due, _), rank, _)| (due, rank))
                    .collect(),
            }))
        })
    }
}
