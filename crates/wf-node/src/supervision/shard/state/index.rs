//! The claim index: due Flows by queue, leased ones by lease deadline, and
//! the FIFO lanes and catalog beside them (ADR-011, ADR-013, ADR-014 steps
//! 9b and 11).

mod buckets;

use super::super::TypeMask;
#[cfg(test)]
use super::super::{ShardSummary, TYPE_BUCKETS};
use super::claim::Due;
use super::cold::names::{Names, STATE_RUNNING, is_terminal_id};
use super::records::SlotId;
use super::{Entry, Key, Map, QueueKey, ShardState};

pub(super) use buckets::TypeBucketCounts;

/// Mutable queue counter references updated on queue insert/remove.
pub(super) struct QueueCounters<'a> {
    pub(super) ready: &'a mut u64,
    pub(super) ready_by_priority: &'a mut [u64; 3],
    pub(super) leased: &'a mut u64,
    pub(super) leased_by_bucket: &'a mut Map<(u32, u32), u64>,
    pub(super) type_buckets: &'a mut TypeBucketCounts,
    pub(super) names: &'a Names,
}

/// Adjusts `ready`/`ready_by_priority`/`leased`/`leased_by_bucket` and
/// per-type 64-bucket presence counts.
pub(super) fn count_queue(
    counters: &mut QueueCounters<'_>,
    queue: QueueKey,
    part_id: u32,
    added: bool,
) {
    counters.type_buckets.record(counters.names, queue, added);
    let step = |counter: &mut u64| {
        *counter = if added {
            counter.saturating_add(1)
        } else {
            counter.saturating_sub(1)
        };
    };
    if queue.state_id == STATE_RUNNING {
        step(counters.leased);
        let bucket = (queue.type_id, part_id);
        if added {
            step(counters.leased_by_bucket.entry(bucket).or_insert(0));
        } else if let Some(entry) = counters.leased_by_bucket.get_mut(&bucket) {
            step(entry);
        }
        return;
    }
    step(counters.ready);
    if let Some(counter) = counters
        .ready_by_priority
        .get_mut(usize::from(queue.priority))
    {
        step(counter);
    }
}

/// Inserts `(slot, slot_id)` into `queues[queue]` and increments counters.
pub(super) fn queue_insert_in(
    queues: &mut Map<QueueKey, Due>,
    counters: &mut QueueCounters<'_>,
    queue: QueueKey,
    part_id: u32,
    slot: (u64, u64),
    slot_id: SlotId,
) {
    count_queue(counters, queue, part_id, true);
    let due_map = queues.entry(queue).or_default();
    if queue.state_id == STATE_RUNNING {
        let prev_head = due_map
            .first_key_value()
            .map(|(&(deadline, _), _)| deadline);
        due_map.insert(slot, slot_id);
        if prev_head.is_none_or(|old| slot.0 < old) {
            counters
                .type_buckets
                .update_running_head(queue, prev_head, Some(slot.0));
        }
    } else {
        due_map.insert(slot, slot_id);
    }
}

/// Removes `(slot, slot_id)` from `queues[queue]` and decrements counters;
/// empty inner maps stay allocated transiently to avoid alloc/free oscillation
/// and are pruned on snapshot/export.
pub(super) fn queue_remove_in(
    queues: &mut Map<QueueKey, Due>,
    counters: &mut QueueCounters<'_>,
    queue: QueueKey,
    part_id: u32,
    slot: (u64, u64),
    slot_id: SlotId,
) {
    let Some(due_map) = queues.get_mut(&queue) else {
        return;
    };
    if queue.state_id == STATE_RUNNING {
        let prev_head = due_map
            .first_key_value()
            .map(|(&(deadline, _), _)| deadline);
        let removed = due_map
            .remove(&slot)
            .is_some_and(|indexed| indexed == slot_id);
        if removed {
            let next_head = due_map
                .first_key_value()
                .map(|(&(deadline, _), _)| deadline);
            counters
                .type_buckets
                .update_running_head(queue, prev_head, next_head);
            count_queue(counters, queue, part_id, false);
        }
    } else if due_map
        .remove(&slot)
        .is_some_and(|indexed| indexed == slot_id)
    {
        count_queue(counters, queue, part_id, false);
    }
}

/// Updates a leased running Flow's deadline slot in place while keeping the
/// incremental earliest-lease heap synchronized.
pub(super) fn queue_move_running_in(
    queues: &mut Map<QueueKey, Due>,
    type_buckets: &mut TypeBucketCounts,
    queue: QueueKey,
    old_slot: Option<(u64, u64)>,
    new_slot: (u64, u64),
    slot_id: SlotId,
) {
    if let Some(due_map) = queues.get_mut(&queue) {
        let prev_head = due_map
            .first_key_value()
            .map(|(&(deadline, _), _)| deadline);
        if let Some(old) = old_slot {
            let _ = due_map.remove(&old);
        }
        due_map.insert(new_slot, slot_id);
        let next_head = due_map
            .first_key_value()
            .map(|(&(deadline, _), _)| deadline);
        type_buckets.update_running_head(queue, prev_head, next_head);
    }
}

impl ShardState {
    /// Per-`flow_type` 256-bucket presence bitmasks (`ready` by priority
    /// `0..=2` and `leased`), maintained incrementally in O(1).
    pub(crate) const fn type_bucket_masks(&self) -> ([TypeMask; 3], TypeMask) {
        self.type_buckets.masks()
    }

    /// Recomputes per-bucket counts, 256-bit masks, and earliest running lease
    /// from `self.queues` and verifies exact equality with [`TypeBucketCounts`].
    #[cfg(test)]
    pub(crate) fn check_type_bucket_invariants(&self) -> Result<(), String> {
        let mut expected_ready = [[0_u64; TYPE_BUCKETS]; 3];
        let mut expected_leased = [0_u64; TYPE_BUCKETS];
        let mut expected_ready_masks = [[0_u64; 4]; 3];
        let mut expected_leased_mask = [0_u64; 4];
        let mut expected_earliest = u64::MAX;
        for (queue, due) in &self.queues {
            let count = u64::try_from(due.len()).unwrap_or(u64::MAX);
            let Some(name) = (count > 0)
                .then(|| self.names.name(queue.type_id))
                .flatten()
            else {
                continue;
            };
            let bucket = ShardSummary::type_bucket(name);
            let (word, bit) = ShardSummary::type_bit(name);
            if queue.state_id == STATE_RUNNING {
                let first = due.first_key_value().map(|(&(d, _), _)| d);
                expected_earliest = expected_earliest.min(first.unwrap_or(u64::MAX));
                expected_leased_mask
                    .get_mut(word)
                    .into_iter()
                    .for_each(|mask| *mask |= bit);
                expected_leased
                    .get_mut(bucket)
                    .into_iter()
                    .for_each(|slot| *slot = slot.saturating_add(count));
                continue;
            }
            let prio = usize::from(queue.priority.min(2));
            if let Some(slot) = expected_ready
                .get_mut(prio)
                .and_then(|row| row.get_mut(bucket))
            {
                *slot = slot.saturating_add(count);
            }
            if let Some(mask) = expected_ready_masks
                .get_mut(prio)
                .and_then(|words| words.get_mut(word))
            {
                *mask |= bit;
            }
        }
        self.type_buckets.verify(
            &expected_ready,
            &expected_leased,
            &expected_ready_masks,
            expected_leased_mask,
            expected_earliest,
        )
    }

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

    pub(super) fn policy_indexed_matches(&self, entry: &Entry) -> bool {
        if !self.live {
            return true;
        }
        let expected = self
            .policy(entry.record.workflow_type())
            .and_then(|installed| installed.policy.indexed_attributes.as_deref())
            .unwrap_or(&[]);
        let current = entry
            .meta
            .as_deref()
            .map_or(&[][..], |meta| meta.indexed_attributes.as_slice());
        current == expected
    }

    /// Re-keys a hot entry in `catalog` and `attr_index` after an in-place
    /// `updated_at` change; caller removes `(old_updated, sequence)` beforehand.
    pub(super) fn reinsert_updated_indexes(&mut self, key: &Key) {
        if let Some(entry) = self.records.hot_key(key) {
            let bucket = (entry.type_id, entry.state_id, entry.part_id);
            let updated = entry.record.updated_at().get();
            let seq = entry.sequence;
            super::catalog::catalog_insert_in(&mut self.catalog, bucket, key, (updated, seq));
            self.attr_index.insert(key, entry);
        }
    }

    pub(super) fn index_and_put(&mut self, key: Key, entry: Entry) {
        self.catalog_insert(&key, &entry);
        self.attr_index.insert(&key, &entry);
        self.lane_insert(&key, &entry);
        let part_id = entry.part_id;
        let queue_slot = Self::queue_slot(&entry);
        let slot_id = self.records.put_hot(key, entry);
        if let Some((queue, slot)) = queue_slot {
            queue_insert_in(
                &mut self.queues,
                &mut QueueCounters {
                    ready: &mut self.ready,
                    ready_by_priority: &mut self.ready_by_priority,
                    leased: &mut self.leased,
                    leased_by_bucket: &mut self.leased_by_bucket,
                    type_buckets: &mut self.type_buckets,
                    names: &self.names,
                },
                queue,
                part_id,
                slot,
                slot_id,
            );
        }
    }

    pub(super) fn unindex(&mut self, key: &Key, slot_id: Option<SlotId>, entry: &Entry) {
        self.catalog_remove(entry);
        self.attr_index
            .remove(entry.sequence, entry.record.updated_at().get());
        self.lane_remove(key, entry);
        if let (Some(slot_id), Some((queue, slot))) = (slot_id, Self::queue_slot(entry)) {
            queue_remove_in(
                &mut self.queues,
                &mut QueueCounters {
                    ready: &mut self.ready,
                    ready_by_priority: &mut self.ready_by_priority,
                    leased: &mut self.leased,
                    leased_by_bucket: &mut self.leased_by_bucket,
                    type_buckets: &mut self.type_buckets,
                    names: &self.names,
                },
                queue,
                entry.part_id,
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
        self.catalog.prune_empty();
        self.attr_index.prune_empty();
        self.leased_by_bucket.retain(|_, count| *count > 0);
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
        self.cold.reader.borrow_mut().clear_scratch();
        self.partitions.keep_only(
            self.catalog
                .keys()
                .map(|&(_, _, part)| part)
                .chain(self.freed.active_part_ids()),
        );
    }
}

#[cfg(test)]
mod tests;
