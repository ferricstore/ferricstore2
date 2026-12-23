//! Waiter-thread state (`Board`): O(1) safe slab, partition-indexed
//! per-`flow_type` FIFO queues, O(1) cancel-epoch fast path, counted wakeups,
//! and due-timer propagation.

mod dispatch;

use std::collections::BTreeSet;
#[cfg(test)]
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use foldhash::{HashMap, HashMapExt};
use wf_application::commands::queue::Cancellation;

use super::epochs::EpochTable;
use super::model::PartitionScope;
use super::queues::{Entry, QueueSlot, Slab, TypeQueues};
use super::{Arrival, MAX_PARKED, Parked, Wake};

/// Max waiters inspected while propagating a departing waiter's `due` timer.
const DUE_PROPAGATE_SCAN: usize = 64;
/// Max total waiters visited by `find_untold` (including non-matching entries)
/// so disconnect bursts stay O(1) per departing waiter.
const DUE_UNTOLD_VISIT_CAP: usize = DUE_PROPAGATE_SCAN.saturating_mul(4);

/// Deferred waiter callback queued for invocation after board updates finish.
pub(super) type PendingWake = (Box<dyn FnOnce(Wake) + Send>, Wake);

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

    pub(super) fn park_into(
        &mut self,
        mut parked: Parked,
        now: Instant,
        wakes: &mut Vec<PendingWake>,
    ) {
        if parked.is_cancelled() {
            self.hand_on(&mut parked);
            wakes.push((parked.resume, Wake::Cancelled));
            return;
        }
        if matches!(parked.scope, PartitionScope::TimerOnly) {
            let wake = if self.live >= MAX_PARKED {
                Some(Wake::Full)
            } else if parked.deadline.is_some_and(|deadline| deadline <= now) {
                Some(Wake::Expired)
            } else {
                None
            };
            if let Some(wake) = wake {
                wakes.push((parked.resume, wake));
                return;
            }
            self.insert(parked, None);
            return;
        }
        let bucket = EpochTable::bucket_index(&parked.flow_type);
        let current = self.epochs.park_enter(bucket, parked.takes, now);
        if current != parked.epoch {
            self.epochs.park_leave(bucket, parked.takes, now);
            let wake = parked.look_again();
            wakes.push((parked.resume, wake));
            return;
        }
        let wake = if self.live >= MAX_PARKED {
            Some(Wake::Full)
        } else if parked.deadline.is_some_and(|deadline| deadline <= now) {
            Some(Wake::Expired)
        } else {
            None
        };
        if let Some(wake) = wake {
            self.epochs.park_leave(bucket, parked.takes, now);
            self.hand_on(&mut parked);
            wakes.push((parked.resume, wake));
            return;
        }
        self.insert(parked, Some(bucket));
    }

    fn insert(&mut self, parked: Parked, bucket: Option<usize>) {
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
        let (queue_slot, prev) = if bucket.is_some() {
            let (slot, prev) = self.link_tail(&parked, (id, seq));
            (Some(slot), prev)
        } else {
            (None, None)
        };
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
        parked: &Parked,
        (id, seq): (usize, u64),
    ) -> (QueueSlot, Option<usize>) {
        let (slot, old_tail) = if let Some(queues) = self.by_type.get_mut(&parked.flow_type) {
            queues.link_tail(parked, (id, seq))
        } else {
            let mut queues = TypeQueues::default();
            let linked = queues.link_tail(parked, (id, seq));
            self.by_type.insert(parked.flow_type.clone(), queues);
            linked
        };
        if let Some(old_tail) = old_tail
            && let Some(tail_entry) = self.slab.get_mut(old_tail)
        {
            tail_entry.next = Some(id);
        }
        (slot, old_tail)
    }

    fn unlink(&mut self, id: usize, now: Instant) -> Option<Entry> {
        let entry = self.slab.take(id)?;
        self.live = self.live.saturating_sub(1);
        #[cfg(test)]
        self.live_gauge.store(self.live, Ordering::Relaxed);
        if let Some(bucket) = entry.bucket {
            self.epochs.park_leave(bucket, entry.parked.takes, now);
        }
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
        if let Some(slot) = entry.queue_slot {
            self.unlink_queue(&entry, slot);
        }
        self.slab.release(id, self.live);
        Some(entry)
    }

    fn unlink_queue(&mut self, entry: &Entry, slot: QueueSlot) {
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
            queues.unlink(slot, entry);
            queues.is_empty()
        } else {
            false
        };
        if empty {
            self.by_type.remove(&entry.parked.flow_type);
        }
    }

    fn resume_into(&mut self, id: usize, wake: Wake, now: Instant, wakes: &mut Vec<PendingWake>) {
        let Some(mut entry) = self.unlink(id, now) else {
            return;
        };
        self.hand_on(&mut entry.parked);
        wakes.push((entry.parked.resume, wake));
    }

    /// Evicts a removable waiter by its non-zero tag in O(1) without calling
    /// its resume callback, preserving due-timer propagation.
    pub(super) fn remove_by_tag(&mut self, tag: u64, now: Instant) {
        let Some(id) = self.by_tag.remove(&tag) else {
            return;
        };
        if let Some(mut removed) = self.unlink(id, now) {
            self.hand_on(&mut removed.parked);
        }
    }

    /// Arms or updates the `due` timer on an already-parked tagged waiter in
    /// O(1) (no-op if the waiter already fired or was evicted).
    pub(super) fn arm_timer(&mut self, tag: u64, due: Instant) {
        let Some(&id) = self.by_tag.get(&tag) else {
            return;
        };
        let Some(entry) = self.slab.get_mut(id) else {
            return;
        };
        if let Some(old_timer) = entry.parked.timer() {
            self.timers.remove(&(old_timer, id));
        }
        entry.parked.due = Some(due);
        if let Some(new_timer) = entry.parked.timer() {
            self.timers.insert((new_timer, id));
        }
    }

    /// Hands on when the Flow that a waiter which leaves knows of falls due,
    /// with the arrival that told of it, so that scheduled Flows and expiring
    /// leases never lose wakeups. A waiter keeps the soonest it is told; what
    /// that displaces goes to the next.
    fn hand_on(&mut self, leaving: &mut Parked) {
        if matches!(leaving.scope, PartitionScope::TimerOnly) {
            return;
        }
        let mut told = leaving.due.map(|at| (at, leaving.woken.take()));
        while let Some((at, woken)) = told.take() {
            let target = match &woken {
                Some(woken) => self.find_untold(&woken.arrival, at),
                None => self.find_due_target(leaving, at),
            };
            let Some(id) = target else {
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
            let later = entry.parked.due.replace(at);
            let displaced = std::mem::replace(&mut entry.parked.woken, woken);
            if let Some(new_timer) = entry.parked.timer() {
                self.timers.insert((new_timer, id));
            }
            told = later.zip(displaced).map(|(at, woken)| (at, Some(woken)));
        }
    }

    /// The longest parked waiter that may take a Flow of `arrival` and would
    /// not look by `at`. Those that would may take another Flow then and leave,
    /// but not more than a few in one go.
    fn find_untold(&self, arrival: &Arrival, at: Instant) -> Option<usize> {
        let queues = self.by_type.get(&arrival.flow_type)?;
        let (mut broad, mut specific) = queues.heads_for(&arrival.partition);
        let mut budget = DUE_PROPAGATE_SCAN;
        let mut visited = DUE_UNTOLD_VISIT_CAP;
        while budget > 0
            && visited > 0
            && let Some((from_broad, id)) = self.slab.pick_next_head(broad, specific)
        {
            visited = visited.saturating_sub(1);
            let entry = self.slab.get(id)?;
            if from_broad {
                broad = entry.next;
            } else {
                specific = entry.next;
            }
            if !entry.parked.may_take(arrival) {
                continue;
            }
            if entry.parked.due.is_none_or(|due| due > at) {
                return Some(id);
            }
            budget = budget.saturating_sub(1);
        }
        None
    }

    fn find_due_target(&self, departing: &Parked, at: Instant) -> Option<usize> {
        let queues = self.by_type.get(&departing.flow_type)?;
        let mut budget = DUE_PROPAGATE_SCAN;
        let mut fallback = None;
        queues.visit_due_heads(&departing.scope, |head| {
            self.slab
                .scan_due_chain(Some(head), departing, at, &mut budget, &mut fallback)
        })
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
        let now = Instant::now();
        for entry in self.slab.slots.drain(..).flatten() {
            if let Some(bucket) = entry.bucket {
                self.epochs.park_leave(bucket, entry.parked.takes, now);
            }
            (entry.parked.resume)(Wake::Stopped);
        }
    }
}
