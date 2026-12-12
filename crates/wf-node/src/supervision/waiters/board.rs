//! Waiter-thread state (`Board`): O(1) safe slab + per-`flow_type` doubly-linked
//! FIFO queues, counted wakeups, timer expiry, and cancellation sweeps.

use std::collections::BTreeSet;
#[cfg(test)]
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use foldhash::{HashMap, HashMapExt};

use super::epochs::EpochTable;
use super::model::WaiterAction;
use super::{Arrival, MAX_PARKED, Parked, Wake};

/// Shrink the slab backing store once completely empty past this capacity.
const SLAB_SHRINK_THRESHOLD: usize = 4_096;
/// Warm capacity kept when shrinking an emptied slab.
const SLAB_WARM_CAPACITY: usize = 256;
/// Max waiters inspected while propagating a departing waiter's `due` timer.
const DUE_PROPAGATE_SCAN: usize = 64;

type PendingWake = (Box<dyn FnOnce(Wake) + Send>, Wake);

/// Head and tail slab indices of one `flow_type`'s FIFO waiter queue.
#[derive(Clone, Copy, Debug)]
struct Queue {
    head: usize,
    tail: usize,
}

/// One parked waiter stored in [`Board::slots`] and linked into its
/// `flow_type` FIFO queue.
struct Entry {
    parked: Parked,
    prev: Option<usize>,
    next: Option<usize>,
    bucket: usize,
}

/// Waiter-thread-owned registry of all currently parked blocking claims.
pub(super) struct Board {
    slots: Vec<Option<Entry>>,
    free: Vec<usize>,
    live: usize,
    cancellable: usize,
    custom_clock: usize,
    by_type: HashMap<Vec<u8>, Queue>,
    by_tag: HashMap<u64, usize>,
    timers: BTreeSet<(Instant, usize)>,
    epochs: EpochTable,
    #[cfg(test)]
    live_gauge: Arc<AtomicUsize>,
}

impl Board {
    pub(super) fn new(epochs: EpochTable) -> Self {
        Self {
            slots: Vec::new(),
            free: Vec::new(),
            live: 0,
            cancellable: 0,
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
        let id = self.alloc_slot();
        if let Some(at) = parked.timer() {
            self.timers.insert((at, id));
        }
        if parked.cancellation.is_some() {
            self.cancellable = self.cancellable.saturating_add(1);
        }
        if parked.custom_clock {
            self.custom_clock = self.custom_clock.saturating_add(1);
        }
        let prev = self.link_tail(&parked.flow_type, id);
        if parked.tag != 0 {
            self.by_tag.insert(parked.tag, id);
        }
        let entry = Entry {
            parked,
            prev,
            next: None,
            bucket,
        };
        if let Some(slot) = self.slots.get_mut(id) {
            *slot = Some(entry);
        }
        self.live = self.live.saturating_add(1);
        #[cfg(test)]
        self.live_gauge.store(self.live, Ordering::Relaxed);
    }

    fn alloc_slot(&mut self) -> usize {
        if let Some(id) = self.free.pop() {
            return id;
        }
        let id = self.slots.len();
        self.slots.push(None);
        id
    }

    fn link_tail(&mut self, flow_type: &[u8], id: usize) -> Option<usize> {
        if let Some(queue) = self.by_type.get_mut(flow_type) {
            let old_tail = queue.tail;
            queue.tail = id;
            if let Some(Some(tail_entry)) = self.slots.get_mut(old_tail) {
                tail_entry.next = Some(id);
            }
            Some(old_tail)
        } else {
            self.by_type
                .insert(flow_type.to_vec(), Queue { head: id, tail: id });
            None
        }
    }

    fn unlink(&mut self, id: usize) -> Option<Entry> {
        let entry = self.slots.get_mut(id)?.take()?;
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
        self.free.push(id);
        if self.live == 0 && self.slots.capacity() > SLAB_SHRINK_THRESHOLD {
            self.slots.clear();
            self.slots.shrink_to(SLAB_WARM_CAPACITY);
            self.free.clear();
            self.free.shrink_to(SLAB_WARM_CAPACITY);
        }
        Some(entry)
    }

    fn unlink_queue(&mut self, entry: &Entry) {
        if let Some(prev) = entry.prev
            && let Some(Some(prev_entry)) = self.slots.get_mut(prev)
        {
            prev_entry.next = entry.next;
        }
        if let Some(next) = entry.next
            && let Some(Some(next_entry)) = self.slots.get_mut(next)
        {
            next_entry.prev = entry.prev;
        }
        match (entry.prev, entry.next) {
            (None, None) => {
                self.by_type.remove(&entry.parked.flow_type);
            }
            (None, Some(next)) => {
                if let Some(queue) = self.by_type.get_mut(&entry.parked.flow_type) {
                    queue.head = next;
                }
            }
            (Some(prev), None) => {
                if let Some(queue) = self.by_type.get_mut(&entry.parked.flow_type) {
                    queue.tail = prev;
                }
            }
            (Some(_), Some(_)) => {}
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
    /// compatible waiter remaining in the same `flow_type` queue so
    /// future-scheduled Flows and expiring leases never lose wakeups. A
    /// counted wake wakes only some waiters, so a retried waiter may be the
    /// only one holding a due time; it may take another Flow and never park
    /// again.
    fn propagate_due_from(&mut self, departing: &Parked, now: Instant) {
        let Some(at) = departing.due.filter(|&due| due > now) else {
            return;
        };
        let Some(id) = self.find_due_target(departing, at) else {
            return;
        };
        let Some(Some(entry)) = self.slots.get_mut(id) else {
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
        let mut cursor = self.by_type.get(&departing.flow_type).map(|q| q.head);
        let mut fallback: Option<usize> = None;
        for _ in 0..DUE_PROPAGATE_SCAN {
            let id = cursor?;
            let entry = self.slots.get(id)?.as_ref()?;
            if fallback.is_none() {
                fallback = Some(id);
            }
            if entry.parked.compatible_due(departing) {
                return entry
                    .parked
                    .due
                    .is_none_or(|existing| existing > at)
                    .then_some(id);
            }
            cursor = entry.next;
        }
        fallback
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
        let mut cursor = self.by_type.get(&arrival.flow_type).map(|q| q.head);
        while let Some(id) = cursor {
            if remaining == 0 && self.custom_clock == 0 {
                break;
            }
            let Some(Some(entry)) = self.slots.get(id) else {
                break;
            };
            let next = entry.next;
            let action = entry.parked.classify(arrival, now, remaining);
            self.apply_arrival_action(id, action, now, &mut remaining, wakes);
            cursor = next;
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
        while let Some(&(at, id)) = self.timers.first() {
            if at > now {
                break;
            }
            self.timers.remove(&(at, id));
            let expired = self
                .slots
                .get(id)
                .and_then(Option::as_ref)
                .is_some_and(|entry| {
                    entry
                        .parked
                        .deadline
                        .is_some_and(|deadline| deadline <= now)
                });
            let wake = if expired { Wake::Expired } else { Wake::Retry };
            self.resume(id, wake, now);
        }
    }

    pub(super) fn cancelled(&mut self, now: Instant) {
        if self.cancellable == 0 {
            return;
        }
        let gone: Vec<usize> = self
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
        self.free.clear();
        self.live = 0;
        #[cfg(test)]
        self.live_gauge.store(0, Ordering::Relaxed);
        self.cancellable = 0;
        self.custom_clock = 0;
        for entry in self.slots.drain(..).flatten() {
            self.epochs.park_leave(entry.bucket);
            (entry.parked.resume)(Wake::Stopped);
        }
    }
}
