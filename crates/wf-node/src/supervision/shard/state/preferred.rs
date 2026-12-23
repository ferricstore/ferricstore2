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

use wf_application::commands::queue::ClaimFlows;

use super::ordered::OrderedMap;
use super::upkeep::shrink_map;
use super::{Map, QueueKey, ShardState};

#[cfg(test)]
mod tests;

/// How long a pair no claim names keeps its index.
const KEPT_MS: u64 = 600_000;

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

    /// Drops the pairs no claim has named for [`KEPT_MS`].
    pub(super) fn forget_unused(&mut self, now: u64) {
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

    pub(super) fn clear(&mut self) {
        self.pairs = Map::default();
    }
}

impl ShardState {
    /// Has the index of every partition `request` prefers that has Flows here,
    /// building what is missing in one walk of its type's queues.
    pub(super) fn track_preferred(&mut self, now: u64, request: &ClaimFlows) {
        let Some(prefer) = request.prefer.as_deref() else {
            return;
        };
        let Some(type_id) = self.names.lookup(&request.flow_type) else {
            return;
        };
        let mut missing: Vec<u32> = Vec::new();
        for partition in &prefer.partitions {
            if let Some(part_id) = self.partitions.lookup(partition)
                && !self.preferred.used((type_id, part_id), now)
            {
                missing.push(part_id);
            }
        }
        if missing.is_empty() {
            return;
        }
        for &part_id in &missing {
            let tracked = self.preferred.pairs.entry((type_id, part_id)).or_default();
            tracked.used_at = now;
        }
        let queues = self.queues.iter();
        for (&queue, due) in queues.filter(|(queue, _)| queue.type_id == type_id) {
            let parts = (due.iter())
                .filter_map(|(&slot, &id)| Some((slot, self.records.slot(id)?.part_id)))
                .filter(|(_, part_id)| missing.contains(part_id));
            for (slot, part_id) in parts {
                self.preferred.added(queue, part_id, slot);
            }
        }
    }
}
