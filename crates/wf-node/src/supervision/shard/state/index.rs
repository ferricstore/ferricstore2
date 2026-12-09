//! The claim index: due Flows by queue, leased ones by lease deadline, and
//! the FIFO lanes and catalog beside them (ADR-011, ADR-013, ADR-014 steps
//! 9b and 11).

use wf_domain::workflow::WorkflowStatus;

use super::claim::Due;
use super::cold::names::STATE_RUNNING;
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

/// Inserts `(slot, key)` into `queues[queue]` and increments counters.
pub(super) fn queue_insert_in(
    queues: &mut Map<QueueKey, Due>,
    counters: &mut (&mut u64, &mut [u64; 3], &mut u64),
    queue: QueueKey,
    slot: (u64, u64),
    key: &Key,
) {
    count_queue(counters.0, counters.1, counters.2, queue, true);
    queues.entry(queue).or_default().insert(slot, key.clone());
}

/// Removes `(slot, key)` from `queues[queue]` and decrements counters; empty
/// inner maps stay allocated transiently to avoid alloc/free oscillation and
/// are pruned on snapshot/export.
pub(super) fn queue_remove_in(
    queues: &mut Map<QueueKey, Due>,
    counters: &mut (&mut u64, &mut [u64; 3], &mut u64),
    queue: QueueKey,
    slot: (u64, u64),
    key: &Key,
) {
    let removed = queues
        .get_mut(&queue)
        .is_some_and(|due| due.remove(&slot).is_some_and(|indexed| indexed == *key));
    if removed {
        count_queue(counters.0, counters.1, counters.2, queue, false);
    }
}

impl ShardState {
    /// The index entry of a record: due time for a scheduled unleased record,
    /// lease deadline for a leased running one.
    pub(super) fn queue_slot(entry: &Entry) -> Option<(QueueKey, (u64, u64))> {
        let record = &entry.record;
        let due = match (record.status(), record.lease()) {
            (WorkflowStatus::Scheduled, None) => record.next_run_at()?,
            (_, Some(lease)) if entry.state_id == STATE_RUNNING => lease.deadline,
            _ => return None,
        };
        let queue = QueueKey {
            type_id: entry.type_id,
            state_id: entry.state_id,
            priority: entry.priority,
        };
        Some((queue, (due.get(), entry.sequence)))
    }

    pub(super) fn index(&mut self, key: &Key, entry: &Entry) {
        self.catalog_insert(key, entry);
        self.lane_insert(key, entry);
        if let Some((queue, slot)) = Self::queue_slot(entry) {
            queue_insert_in(
                &mut self.queues,
                &mut (
                    &mut self.ready,
                    &mut self.ready_by_priority,
                    &mut self.leased,
                ),
                queue,
                slot,
                key,
            );
        }
    }

    pub(super) fn unindex(&mut self, key: &Key, entry: &Entry) {
        self.catalog_remove(entry);
        self.lane_remove(key, entry);
        if let Some((queue, slot)) = Self::queue_slot(entry) {
            queue_remove_in(
                &mut self.queues,
                &mut (
                    &mut self.ready,
                    &mut self.ready_by_priority,
                    &mut self.leased,
                ),
                queue,
                slot,
                key,
            );
        }
    }

    /// Drops empty inner maps left by transient queue drains, and gives back
    /// the numbers of partitions no Flow is in any more: every Flow, hot or
    /// on disk, is in the catalog under its partition's number.
    pub(super) fn prune_empty_indexes(&mut self) {
        self.queues.retain(|_, due| !due.is_empty());
        self.catalog.retain(|_, members| !members.is_empty());
        self.partitions
            .keep_only(self.catalog.keys().map(|&(_, _, part)| part));
    }
}
