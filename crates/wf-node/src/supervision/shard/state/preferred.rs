//! Due times by partition, for the partitions claims prefer (ADR-050).
//!
//! The due queues are ordered over every partition, so finding a claim's
//! preferred partition there would walk past the backlog of all others. For
//! each type and partition a claim has preferred, this index holds the due
//! times and creation sequences of the Flows the queues hold. The first claim
//! that names a pair builds it from the queues; from then on every change of a
//! queue changes it too. It never names a slot, so a compaction leaves it
//! alone, and it is keyed by the partition's number, as the Flows are, so a
//! number given back and used again stays right. A pair no claim has named for
//! a while is dropped by idle upkeep. Nothing of it is stored.

use wf_application::commands::queue::{ClaimFlows, Preference};

use super::cold::names::is_terminal_id;
use super::ordered::OrderedMap;
use super::upkeep::shrink_map;
use super::{Map, QueueKey, ShardState};

#[cfg(test)]
mod tests;

/// How long a pair no claim names keeps its index.
const KEPT_MS: u64 = 600_000;
/// Hard cap on simultaneously tracked `(type_id, part_id)` pairs per shard.
const MAX_TRACKED_PAIRS: usize = 4_096;
/// Cooldown between periodic unused-pair sweeps on busy shards.
const PRUNE_EVERY_MS: u64 = 60_000;

/// Due times and creation sequences, in order.
pub(super) type Times = OrderedMap<(u64, u64), ()>;

/// The queued Flows of one type in one partition.
#[derive(Default)]
struct Tracked {
    /// By state and priority.
    queues: Map<(u32, u8), Times>,
    /// When a claim last preferred it.
    used_at: u64,
}

/// The queued Flows of the partitions claims prefer, by type and partition
/// number.
#[derive(Default)]
pub(super) struct Preferred {
    pairs: Map<(u32, u32), Tracked>,
    last_pruned_at: u64,
}

impl Preferred {
    #[inline]
    fn of(&mut self, queue: QueueKey, part_id: u32) -> Option<&mut Tracked> {
        if self.pairs.is_empty() {
            return None;
        }
        self.pairs.get_mut(&(queue.type_id, part_id))
    }

    /// Follows `slot` into `queue`.
    #[inline]
    pub(super) fn added(&mut self, queue: QueueKey, part_id: u32, slot: (u64, u64)) {
        if let Some(tracked) = self.of(queue, part_id) {
            let times = tracked.queues.entry((queue.state_id, queue.priority));
            times.or_default().insert(slot, ());
        }
    }

    /// Follows `slot` out of `queue`.
    #[inline]
    pub(super) fn removed(&mut self, queue: QueueKey, part_id: u32, slot: (u64, u64)) {
        if let Some(tracked) = self.of(queue, part_id)
            && let Some(times) = tracked.queues.get_mut(&(queue.state_id, queue.priority))
        {
            times.remove(&slot);
        }
    }

    /// The Flows of `queue` in partition `part_id`; `None` with none, and for
    /// a pair no claim has named.
    pub(super) fn times(&self, queue: QueueKey, part_id: u32) -> Option<&Times> {
        let tracked = self.pairs.get(&(queue.type_id, part_id))?;
        tracked.queues.get(&(queue.state_id, queue.priority))
    }

    /// Whether a claim has named the pair.
    pub(super) fn tracks(&self, type_id: u32, part_id: u32) -> bool {
        self.pairs.contains_key(&(type_id, part_id))
    }

    /// Notes a claim at `now`; whether the pair was tracked already.
    fn used(&mut self, pair: (u32, u32), now: u64) -> bool {
        let Some(tracked) = self.pairs.get_mut(&pair) else {
            return false;
        };
        tracked.used_at = tracked.used_at.max(now);
        true
    }

    /// Evicts `count` tracked pairs with the oldest `used_at` timestamps.
    fn evict_oldest(&mut self, count: usize) {
        if count == 0 || self.pairs.is_empty() {
            return;
        }
        if count >= self.pairs.len() {
            self.pairs.clear();
            return;
        }
        if count == 1
            && let Some(victim) = self
                .pairs
                .iter()
                .min_by_key(|(key, tracked)| (tracked.used_at, **key))
                .map(|(&key, _)| key)
        {
            self.pairs.remove(&victim);
            return;
        }
        let mut by_age: Vec<(u64, (u32, u32))> = self
            .pairs
            .iter()
            .map(|(&key, tracked)| (tracked.used_at, key))
            .collect();
        if let Some(pivot) = count.checked_sub(1) {
            by_age.select_nth_unstable(pivot);
        }
        for &(_, key) in by_age.get(..count).unwrap_or_default() {
            self.pairs.remove(&key);
        }
    }

    /// Ensures room for `needed` newly tracked pairs without exceeding
    /// [`MAX_TRACKED_PAIRS`].
    fn make_room(&mut self, needed: usize) {
        let room = needed.min(MAX_TRACKED_PAIRS);
        let overflow = self
            .pairs
            .len()
            .saturating_add(room)
            .saturating_sub(MAX_TRACKED_PAIRS);
        if overflow > 0 {
            self.evict_oldest(overflow);
        }
    }

    /// Drops the pairs no claim has named for [`KEPT_MS`].
    pub(super) fn forget_unused(&mut self, now: u64) {
        self.last_pruned_at = self.last_pruned_at.max(now);
        if self.pairs.is_empty() {
            return;
        }
        self.pairs
            .retain(|_, tracked| now.saturating_sub(tracked.used_at) < KEPT_MS);
        for tracked in self.pairs.values_mut() {
            tracked.queues.retain(|_, times| !times.is_empty());
        }
        shrink_map(&mut self.pairs);
    }

    /// Drops unused pairs at most once per [`PRUNE_EVERY_MS`]; returns in O(1)
    /// when nothing is tracked or the cooldown has not elapsed.
    pub(super) fn forget_unused_if_due(&mut self, now: u64) {
        if self.pairs.is_empty() || now < self.last_pruned_at.saturating_add(PRUNE_EVERY_MS) {
            return;
        }
        self.forget_unused(now);
    }

    pub(super) fn clear(&mut self) {
        self.pairs = Map::default();
        self.last_pruned_at = 0;
    }
}

impl ShardState {
    /// Drops preferred-partition indexes that no claim has named for
    /// [`KEPT_MS`], gated by [`PRUNE_EVERY_MS`] so busy shards that never idle
    /// still prune stale pairs.
    pub(crate) fn forget_unused_preferred(&mut self, now: u64) {
        self.preferred.forget_unused_if_due(now);
    }

    /// Whether `(type_id, part_id)` holds at least one non-terminal Flow in
    /// the catalog.
    fn has_non_terminal(&self, type_id: u32, part_id: u32) -> bool {
        self.catalog
            .part_buckets(part_id)
            .iter()
            .any(|&(t, state_id)| {
                t == type_id
                    && !is_terminal_id(state_id)
                    && self
                        .catalog
                        .get(&(type_id, state_id, part_id))
                        .is_some_and(|members| !members.is_empty())
            })
    }

    /// Whether any due or running queue for `type_id` may be non-empty.
    fn type_may_have_queued(&self, type_id: u32) -> bool {
        if self.ready == 0 && self.leased == 0 {
            return false;
        }
        let Some(name) = self.names.name(type_id) else {
            return false;
        };
        let (word, bit) = super::super::ShardSummary::type_bit(name);
        let (ready, leased) = self.type_buckets.masks();
        ready
            .iter()
            .chain(std::iter::once(&leased))
            .any(|mask| mask.get(word).is_some_and(|bits| (bits & bit) != 0))
    }

    /// Has the index of every partition `request` prefers that has
    /// non-terminal Flows here, building what is missing in one walk of its
    /// type's non-empty queues.
    pub(super) fn track_preferred(&mut self, now: u64, request: &ClaimFlows) {
        let Some(prefer) = request.prefer.as_deref() else {
            return;
        };
        let Some(type_id) = self.names.lookup(&request.flow_type) else {
            return;
        };
        let mut missing: Vec<u32> = Vec::new();
        for partition in prefer.partitions.iter().take(Preference::MAX_PARTITIONS) {
            if let Some(part_id) = self.partitions.lookup(partition)
                && !self.preferred.used((type_id, part_id), now)
                && !missing.contains(&part_id)
                && self.has_non_terminal(type_id, part_id)
            {
                missing.push(part_id);
            }
        }
        if missing.is_empty() {
            return;
        }
        self.preferred.make_room(missing.len());
        for &part_id in &missing {
            let tracked = self.preferred.pairs.entry((type_id, part_id)).or_default();
            tracked.used_at = now;
        }
        if !self.type_may_have_queued(type_id) {
            return;
        }
        let queues = self
            .queues
            .iter()
            .filter(|(queue, due)| queue.type_id == type_id && !due.is_empty());
        for (&queue, due) in queues {
            let parts = (due.iter())
                .filter_map(|(&slot, &id)| Some((slot, self.records.slot(id)?.part_id)))
                .filter(|(_, part_id)| missing.contains(part_id));
            for (slot, part_id) in parts {
                self.preferred.added(queue, part_id, slot);
            }
        }
    }
}
