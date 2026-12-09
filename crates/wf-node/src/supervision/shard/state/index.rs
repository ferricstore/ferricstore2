//! The claim index: due Flows by queue, leased ones by lease deadline, and
//! the FIFO lanes and catalog beside them (ADR-011, ADR-013, ADR-014 steps
//! 9b and 11).

use super::claim::Due;
use super::cold::names::{STATE_RUNNING, is_terminal_id};
use super::records::SlotId;
use super::{Entry, Key, Map, QueueKey, ShardState};

/// Adjusts `ready`/`ready_by_priority`/`leased` counts for `queue`.
pub(super) fn count_queue(
    ready: &mut u64,
    ready_by_priority: &mut [u64; 3],
    leased: &mut u64,
    queue: QueueKey,
    added: bool,
) {
    let step = |counter: &mut u64| {
        *counter = if added {
            counter.saturating_add(1)
        } else {
            counter.saturating_sub(1)
        };
    };
    if queue.state_id == STATE_RUNNING {
        step(leased);
        return;
    }
    step(ready);
    if let Some(counter) = ready_by_priority.get_mut(usize::from(queue.priority)) {
        step(counter);
    }
}

/// Inserts `(slot, slot_id)` into `queues[queue]` and increments counters.
pub(super) fn queue_insert_in(
    queues: &mut Map<QueueKey, Due>,
    counters: &mut (&mut u64, &mut [u64; 3], &mut u64),
    queue: QueueKey,
    slot: (u64, u64),
    slot_id: SlotId,
) {
    count_queue(counters.0, counters.1, counters.2, queue, true);
    queues.entry(queue).or_default().insert(slot, slot_id);
}

/// Removes `(slot, slot_id)` from `queues[queue]` and decrements counters;
/// empty inner maps stay allocated transiently to avoid alloc/free oscillation
/// and are pruned on snapshot/export.
pub(super) fn queue_remove_in(
    queues: &mut Map<QueueKey, Due>,
    counters: &mut (&mut u64, &mut [u64; 3], &mut u64),
    queue: QueueKey,
    slot: (u64, u64),
    slot_id: SlotId,
) {
    let removed = queues
        .get_mut(&queue)
        .is_some_and(|due| due.remove(&slot).is_some_and(|indexed| indexed == slot_id));
    if removed {
        count_queue(counters.0, counters.1, counters.2, queue, false);
    }
}

impl ShardState {
    /// Due timestamp of a record using its interned `state_id` with zero
    /// byte comparisons: `next_run_at` for a scheduled unleased non-terminal
    /// record, or lease deadline for a leased running one.
    #[inline]
    pub(super) fn queue_due(entry: &Entry) -> Option<u64> {
        let record = &entry.record;
        if entry.state_id == STATE_RUNNING {
            return record.lease().map(|lease| lease.deadline.get());
        }
        if is_terminal_id(entry.state_id) || record.lease().is_some() {
            return None;
        }
        record
            .next_run_at()
            .map(wf_types::version::TimestampMillis::get)
    }

    /// The index entry of a record: due time for a scheduled unleased record,
    /// lease deadline for a leased running one.
    #[inline]
    pub(super) fn queue_slot(entry: &Entry) -> Option<(QueueKey, (u64, u64))> {
        let due = Self::queue_due(entry)?;
        let queue = QueueKey {
            type_id: entry.type_id,
            state_id: entry.state_id,
            priority: entry.priority,
        };
        Some((queue, (due, entry.sequence)))
    }

    pub(super) fn index_and_put(&mut self, key: Key, entry: Entry) {
        self.catalog_insert(&key, &entry);
        self.lane_insert(&key, &entry);
        let queue_slot = Self::queue_slot(&entry);
        let slot_id = self.records.put_hot(key, entry);
        if let Some((queue, slot)) = queue_slot {
            queue_insert_in(
                &mut self.queues,
                &mut (
                    &mut self.ready,
                    &mut self.ready_by_priority,
                    &mut self.leased,
                ),
                queue,
                slot,
                slot_id,
            );
        }
    }

    pub(super) fn unindex(&mut self, key: &Key, slot_id: Option<SlotId>, entry: &Entry) {
        self.catalog_remove(entry);
        self.lane_remove(key, entry);
        if let (Some(slot_id), Some((queue, slot))) = (slot_id, Self::queue_slot(entry)) {
            queue_remove_in(
                &mut self.queues,
                &mut (
                    &mut self.ready,
                    &mut self.ready_by_priority,
                    &mut self.leased,
                ),
                queue,
                slot,
                slot_id,
            );
        }
    }

    /// Drops empty inner maps left by transient queue drains, compacts the
    /// hot entry slab and updates any relocated queue [`SlotId`]s, shrinks
    /// scratch buffers, and gives back numbers of partitions no Flow is in any
    /// more: every Flow, hot or on disk, is in the catalog under its
    /// partition's number.
    pub(super) fn prune_empty_indexes(&mut self) {
        self.queues.retain(|_, due| !due.is_empty());
        self.catalog.retain(|_, members| !members.is_empty());
        let queues = &mut self.queues;
        self.records.compact(|_, new_slot, entry| {
            if let Some((queue, qslot)) = Self::queue_slot(entry)
                && let Some(due) = queues.get_mut(&queue)
            {
                let _ = due.replace(&qslot, new_slot);
            }
        });
        if self.claim_scratch.capacity() > 64 {
            self.claim_scratch.clear();
            self.claim_scratch.shrink_to_fit();
        }
        if self.token_scratch.capacity() > 128 {
            self.token_scratch.clear();
            self.token_scratch.shrink_to_fit();
        }
        self.partitions
            .keep_only(self.catalog.keys().map(|&(_, _, part)| part));
    }
}
