//! Waiter-thread state (`Board`): O(1) safe slab, partition-indexed
//! per-`flow_type` FIFO queues, O(1) cancel-epoch fast path, counted wakeups,
//! and due-timer propagation.

use std::collections::BTreeSet;
#[cfg(test)]
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use foldhash::{HashMap, HashMapExt};
use wf_application::commands::queue::Cancellation;

use super::epochs::EpochTable;
use super::model::{PartitionScope, WaiterAction};
use super::queues::{Entry, QueueSlot, Slab, TypeQueues};
use super::{Arrival, MAX_PARKED, Parked, Wake};

/// Max waiters inspected while propagating a departing waiter's `due` timer.
const DUE_PROPAGATE_SCAN: usize = 64;

type PendingWake = (Box<dyn FnOnce(Wake) + Send>, Wake);

/// Waiter-thread-owned registry of all currently parked blocking claims.
pub(super) struct Board {
    slab: Slab,
    live: usize,
    cancellable: usize,
    last_cancel_epoch: u64,
    custom_clock: usize,
    by_type: HashMap<Vec<u8>, TypeQueues>,
    by_tag: HashMap<u64, usize>,
    timers: BTreeSet<(Instant, usize)>,
    epochs: EpochTable,
    #[cfg(test)]
    live_gauge: Arc<AtomicUsize>,
}

impl Board {
    pub(super) fn new(epochs: EpochTable) -> Self {
        Self {
            slab: Slab::default(),
            live: 0,
            cancellable: 0,
            last_cancel_epoch: Cancellation::global_epoch(),
            custom_clock: 0,
            by_type: HashMap::new(),
            by_tag: HashMap::new(),
            timers: BTreeSet::new(),
            epochs,
            #[cfg(test)]
            live_gauge: Arc::new(AtomicUsize::new(0)),
        }
    }

    #[cfg(test)]
    pub(super) fn with_live_gauge(mut self, live_gauge: Arc<AtomicUsize>) -> Self {
        self.live_gauge = live_gauge;
        self
    }

    pub(super) fn next_timer(&self) -> Option<Instant> {
        self.timers.first().map(|&(at, _)| at)
    }

    pub(super) fn park(&mut self, parked: Parked, now: Instant) {
        if parked.is_cancelled() {
            self.propagate_due_from(&parked, now);
            (parked.resume)(Wake::Cancelled);
            return;
        }
        let bucket = EpochTable::bucket_index(&parked.flow_type);
        let current = self.epochs.park_enter(bucket);
        let wake = if current != parked.epoch {
            Some(Wake::Retry)
        } else if self.live >= MAX_PARKED {
            Some(Wake::Full)
        } else if parked.deadline.is_some_and(|deadline| deadline <= now) {
            Some(Wake::Expired)
        } else {
            None
        };
        if let Some(wake) = wake {
            self.epochs.park_leave(bucket);
            self.propagate_due_from(&parked, now);
            (parked.resume)(wake);
            return;
        }
        self.insert(parked, bucket);
    }

    fn insert(&mut self, parked: Parked, bucket: usize) {
        let (id, seq) = self.slab.alloc();
        if let Some(at) = parked.timer() {
            self.timers.insert((at, id));
        }
        if parked.cancellation.is_some() {
            self.cancellable = self.cancellable.saturating_add(1);
        }
        if parked.custom_clock {
            self.custom_clock = self.custom_clock.saturating_add(1);
        }
        let (queue_slot, prev) = self.link_tail(&parked.flow_type, &parked.scope, id);
        if parked.tag != 0 {
            self.by_tag.insert(parked.tag, id);
        }
        self.slab.put(
            id,
            Entry {
                parked,
                seq,
                queue_slot,
                prev,
                next: None,
                bucket,
            },
        );
        self.live = self.live.saturating_add(1);
        #[cfg(test)]
        self.live_gauge.store(self.live, Ordering::Relaxed);
    }

    fn link_tail(
        &mut self,
        flow_type: &[u8],
        scope: &PartitionScope,
        id: usize,
    ) -> (QueueSlot, Option<usize>) {
        let (slot, old_tail) = if let Some(queues) = self.by_type.get_mut(flow_type) {
            queues.link_tail(scope, id)
        } else {
            let mut queues = TypeQueues::default();
            let linked = queues.link_tail(scope, id);
            self.by_type.insert(flow_type.to_vec(), queues);
            linked
        };
        if let Some(old_tail) = old_tail
            && let Some(tail_entry) = self.slab.get_mut(old_tail)
        {
            tail_entry.next = Some(id);
        }
        (slot, old_tail)
    }

    fn unlink(&mut self, id: usize) -> Option<Entry> {
        let entry = self.slab.take(id)?;
        self.live = self.live.saturating_sub(1);
        #[cfg(test)]
        self.live_gauge.store(self.live, Ordering::Relaxed);
        self.epochs.park_leave(entry.bucket);
        if entry.parked.tag != 0 {
            self.by_tag.remove(&entry.parked.tag);
        }
        if entry.parked.cancellation.is_some() {
            self.cancellable = self.cancellable.saturating_sub(1);
        }
        if entry.parked.custom_clock {
            self.custom_clock = self.custom_clock.saturating_sub(1);
        }
        if let Some(at) = entry.parked.timer() {
            self.timers.remove(&(at, id));
        }
        self.unlink_queue(&entry);
        self.slab.release(id, self.live);
        Some(entry)
    }

    fn unlink_queue(&mut self, entry: &Entry) {
        if let Some(prev) = entry.prev
            && let Some(prev_entry) = self.slab.get_mut(prev)
        {
            prev_entry.next = entry.next;
        }
        if let Some(next) = entry.next
            && let Some(next_entry) = self.slab.get_mut(next)
        {
            next_entry.prev = entry.prev;
        }
        let empty = if let Some(queues) = self.by_type.get_mut(&entry.parked.flow_type) {
            queues.unlink(
                entry.queue_slot,
                &entry.parked.scope,
                entry.prev,
                entry.next,
            );
            queues.is_empty()
        } else {
            false
        };
        if empty {
            self.by_type.remove(&entry.parked.flow_type);
        }
    }

    fn resume(&mut self, id: usize, wake: Wake, now: Instant) {
        let Some(entry) = self.unlink(id) else {
            return;
        };
        self.propagate_due_from(&entry.parked, now);
        (entry.parked.resume)(wake);
    }

    /// Evicts a removable waiter by its non-zero tag in O(1) without calling
    /// its resume callback, preserving due-timer propagation.
    pub(super) fn remove_by_tag(&mut self, tag: u64, now: Instant) {
        let Some(id) = self.by_tag.remove(&tag) else {
            return;
        };
        if let Some(removed) = self.unlink(id) {
            self.propagate_due_from(&removed.parked, now);
        }
    }

    /// Passes an unexpired `due` timer from any departing waiter to the first
    /// compatible waiter remaining in the same `flow_type` so future-scheduled
    /// Flows and expiring leases never lose wakeups.
    fn propagate_due_from(&mut self, departing: &Parked, now: Instant) {
        let Some(at) = departing.due.filter(|&due| due > now) else {
            return;
        };
        let Some(id) = self.find_due_target(departing, at) else {
            return;
        };
        let Some(entry) = self.slab.get_mut(id) else {
            return;
        };
        if entry.parked.due.is_some_and(|existing| existing <= at) {
            return;
        }
        if let Some(old_timer) = entry.parked.timer() {
            self.timers.remove(&(old_timer, id));
        }
        entry.parked.due = Some(at);
        if let Some(new_timer) = entry.parked.timer() {
            self.timers.insert((new_timer, id));
        }
    }

    fn find_due_target(&self, departing: &Parked, at: Instant) -> Option<usize> {
        let queues = self.by_type.get(&departing.flow_type)?;
        let mut budget = DUE_PROPAGATE_SCAN;
        let mut fallback = None;
        let found = queues.visit_due_heads(&departing.scope, |head| {
            self.slab
                .scan_due_chain(Some(head), departing, at, &mut budget, &mut fallback)
        });
        found.or(fallback)
    }

    pub(super) fn arrived(&mut self, arrivals: &[Arrival], now: Instant) {
        let mut wakes: Vec<PendingWake> = Vec::new();
        for arrival in arrivals {
            self.arrived_one(arrival, now, &mut wakes);
        }
        for (resume, wake) in wakes {
            resume(wake);
        }
    }

    fn arrived_one(&mut self, arrival: &Arrival, now: Instant, wakes: &mut Vec<PendingWake>) {
        let mut remaining = arrival.count.max(1);
        let Some((mut broad, mut specific)) = self
            .by_type
            .get(&arrival.flow_type)
            .map(|queues| queues.heads_for(&arrival.partition))
        else {
            return;
        };
        while let Some((from_broad, id)) = self.slab.pick_next_head(broad, specific) {
            if remaining == 0 && self.custom_clock == 0 {
                break;
            }
            let Some(entry) = self.slab.get(id) else {
                break;
            };
            let next = entry.next;
            let action = entry.parked.classify(arrival, now, remaining);
            if from_broad {
                broad = next;
            } else {
                specific = next;
            }
            self.apply_arrival_action(id, action, now, &mut remaining, wakes);
        }
    }

    fn apply_arrival_action(
        &mut self,
        id: usize,
        action: WaiterAction,
        now: Instant,
        remaining: &mut usize,
        wakes: &mut Vec<PendingWake>,
    ) {
        let wake = match action {
            WaiterAction::Skip => return,
            WaiterAction::Cancel => Wake::Cancelled,
            WaiterAction::Expire => Wake::Expired,
            WaiterAction::WakeGuaranteed | WaiterAction::WakeConservative => Wake::Retry,
        };
        let Some(removed) = self.unlink(id) else {
            return;
        };
        self.propagate_due_from(&removed.parked, now);
        if action == WaiterAction::WakeGuaranteed {
            *remaining = remaining.saturating_sub(1);
        }
        wakes.push((removed.parked.resume, wake));
    }

    pub(super) fn fire(&mut self, now: Instant) {
        let mut wakes: Vec<PendingWake> = Vec::new();
        while let Some(&(at, id)) = self.timers.first() {
            if at > now {
                break;
            }
            self.timers.remove(&(at, id));
            let Some(entry) = self.unlink(id) else {
                continue;
            };
            let expired = entry
                .parked
                .deadline
                .is_some_and(|deadline| deadline <= now);
            self.propagate_due_from(&entry.parked, now);
            let wake = if expired { Wake::Expired } else { Wake::Retry };
            wakes.push((entry.parked.resume, wake));
        }
        for (resume, wake) in wakes {
            resume(wake);
        }
    }

    pub(super) fn cancelled(&mut self, now: Instant) {
        if self.cancellable == 0 {
            self.last_cancel_epoch = Cancellation::global_epoch();
            return;
        }
        let current = Cancellation::global_epoch();
        if current == self.last_cancel_epoch {
            return;
        }
        // Record before scanning so any concurrent `cancel()` after we inspect
        // a slot leaves `global_epoch() > last_cancel_epoch` for the next tick.
        self.last_cancel_epoch = current;
        let gone: Vec<usize> = self
            .slab
            .slots
            .iter()
            .enumerate()
            .filter_map(|(id, slot)| {
                let entry = slot.as_ref()?;
                entry.parked.is_cancelled().then_some(id)
            })
            .collect();
        for id in gone {
            self.resume(id, Wake::Cancelled, now);
        }
    }

    pub(super) fn stop_all(&mut self) {
        self.by_type.clear();
        self.by_tag.clear();
        self.timers.clear();
        self.slab.clear_free();
        self.live = 0;
        #[cfg(test)]
        self.live_gauge.store(self.live, Ordering::Relaxed);
        self.cancellable = 0;
        self.custom_clock = 0;
        for entry in self.slab.slots.drain(..).flatten() {
            self.epochs.park_leave(entry.bucket);
            (entry.parked.resume)(Wake::Stopped);
        }
    }
}
