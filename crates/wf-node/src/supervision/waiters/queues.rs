//! Partition-indexed per-`flow_type` FIFO waiter queues and slab storage for
//! [`super::board::Board`].
//!
//! Splits each `flow_type`'s parked waiters into:
//! - `broad`: `PartitionScope::Any` or multi-partition / auto-listed scopes;
//! - `auto`: `PartitionScope::Auto`;
//! - `named`: single-named-partition `PartitionScope::Listed([Named(name)])`.
//!
//! Arrivals only inspect `broad` + the matching `auto` or `named[name]` queue,
//! merge-walking their heads by monotonic `seq` to preserve strict global FIFO
//! order in O(matched) instead of scanning every parked tenant. Waiters that
//! prefer partitions or states are also in [`Preferring`], which arrivals look
//! at first.

use std::ops::ControlFlow;
use std::time::Instant;

use foldhash::HashMap;
use wf_application::commands::queue::Partition;

use super::Parked;
use super::model::{ArrivalPartition, PartitionScope};
use super::preferring::Preferring;

/// Shrink the slab backing store once completely empty past this capacity.
const SLAB_SHRINK_THRESHOLD: usize = 4_096;
/// Warm capacity kept when shrinking an emptied slab.
const SLAB_WARM_CAPACITY: usize = 256;

/// Head and tail slab indices of one doubly-linked FIFO queue.
#[derive(Clone, Copy, Debug)]
pub(super) struct Queue {
    pub(super) head: usize,
    pub(super) tail: usize,
}

/// Which sub-queue inside [`TypeQueues`] holds a parked waiter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum QueueSlot {
    Broad,
    Auto,
    Named,
}

impl QueueSlot {
    pub(super) fn classify(scope: &PartitionScope) -> Self {
        match scope {
            PartitionScope::Auto => Self::Auto,
            PartitionScope::Listed(listed) if matches!(listed.as_ref(), [Partition::Named(_)]) => {
                Self::Named
            }
            PartitionScope::Any | PartitionScope::Listed(_) | PartitionScope::TimerOnly => {
                Self::Broad
            }
        }
    }

    pub(super) fn named_key(scope: &PartitionScope) -> Option<&[u8]> {
        match scope {
            PartitionScope::Listed(listed) => match listed.as_ref() {
                [Partition::Named(name)] => Some(name.as_slice()),
                _ => None,
            },
            PartitionScope::Any | PartitionScope::Auto | PartitionScope::TimerOnly => None,
        }
    }
}

/// One parked waiter stored in [`Slab`] and linked into its partition-scoped
/// `flow_type` FIFO queue.
pub(super) struct Entry {
    pub(super) parked: Parked,
    pub(super) seq: u64,
    pub(super) queue_slot: Option<QueueSlot>,
    pub(super) prev: Option<usize>,
    pub(super) next: Option<usize>,
    pub(super) bucket: Option<usize>,
}

/// Safe index-addressed slab for parked [`Entry`] nodes.
#[derive(Default)]
pub(super) struct Slab {
    pub(super) slots: Vec<Option<Entry>>,
    free: Vec<usize>,
    next_seq: u64,
}

impl Slab {
    /// The number of the next waiter to park.
    pub(super) fn next_seq(&self) -> u64 {
        self.next_seq
    }

    pub(super) fn alloc(&mut self) -> (usize, u64) {
        let seq = self.next_seq;
        self.next_seq = seq.saturating_add(1);
        if let Some(id) = self.free.pop() {
            return (id, seq);
        }
        let id = self.slots.len();
        self.slots.push(None);
        (id, seq)
    }

    pub(super) fn put(&mut self, id: usize, entry: Entry) {
        if let Some(slot) = self.slots.get_mut(id) {
            *slot = Some(entry);
        }
    }

    pub(super) fn get(&self, id: usize) -> Option<&Entry> {
        self.slots.get(id)?.as_ref()
    }

    pub(super) fn get_mut(&mut self, id: usize) -> Option<&mut Entry> {
        self.slots.get_mut(id)?.as_mut()
    }

    pub(super) fn take(&mut self, id: usize) -> Option<Entry> {
        self.slots.get_mut(id)?.take()
    }

    pub(super) fn release(&mut self, id: usize, live: usize) {
        self.free.push(id);
        if live == 0 && self.slots.capacity() > SLAB_SHRINK_THRESHOLD {
            self.slots.clear();
            self.slots.shrink_to(SLAB_WARM_CAPACITY);
            self.free.clear();
            self.free.shrink_to(SLAB_WARM_CAPACITY);
        }
    }

    pub(super) fn clear_free(&mut self) {
        self.free.clear();
    }

    pub(super) fn pick_next_head(
        &self,
        broad: Option<usize>,
        specific: Option<usize>,
    ) -> Option<(bool, usize)> {
        match (broad, specific) {
            (Some(b), Some(s)) => {
                let b_seq = self.get(b)?.seq;
                let s_seq = self.get(s)?.seq;
                if b_seq <= s_seq {
                    Some((true, b))
                } else {
                    Some((false, s))
                }
            }
            (Some(b), None) => Some((true, b)),
            (None, Some(s)) => Some((false, s)),
            (None, None) => None,
        }
    }

    pub(super) fn scan_due_chain(
        &self,
        mut cursor: Option<usize>,
        departing: &Parked,
        at: Instant,
        budget: &mut usize,
        fallback: &mut Option<usize>,
    ) -> ControlFlow<Option<usize>> {
        while *budget > 0
            && let Some(id) = cursor
        {
            *budget = budget.saturating_sub(1);
            let Some(entry) = self.get(id) else {
                break;
            };
            if fallback.is_none() {
                *fallback = Some(id);
            }
            if entry.parked.compatible_due(departing) {
                let target = entry
                    .parked
                    .due
                    .is_none_or(|existing| existing > at)
                    .then_some(id);
                return ControlFlow::Break(target);
            }
            cursor = entry.next;
        }
        // Only a scan cut short by its budget falls back to the first waiter
        // seen; a queue that ends without a compatible waiter hands on nothing.
        if *budget == 0 {
            ControlFlow::Break(*fallback)
        } else {
            ControlFlow::Continue(())
        }
    }
}

/// All FIFO waiter queues belonging to one `flow_type`.
#[derive(Default)]
pub(super) struct TypeQueues {
    pub(super) broad: Option<Queue>,
    pub(super) auto: Option<Queue>,
    pub(super) named: HashMap<Vec<u8>, Queue>,
    /// Every waiter of the queues above that prefers partitions or states.
    pub(super) preferring: Preferring,
}

impl TypeQueues {
    pub(super) fn is_empty(&self) -> bool {
        self.broad.is_none() && self.auto.is_none() && self.named.is_empty()
    }

    /// Returns `(broad_head, specific_head)` for an arrival's partition scope.
    pub(super) fn heads_for(&self, partition: &ArrivalPartition) -> (Option<usize>, Option<usize>) {
        let broad = self.broad.map(|q| q.head);
        let specific = match partition {
            ArrivalPartition::Auto => self.auto.map(|q| q.head),
            ArrivalPartition::Named(name) => self.named.get(name.as_slice()).map(|q| q.head),
        };
        (broad, specific)
    }

    /// Links the `seq`th waiter that parked as `id`.
    pub(super) fn link_tail(
        &mut self,
        parked: &Parked,
        (id, seq): (usize, u64),
    ) -> (QueueSlot, Option<usize>) {
        let scope = &parked.scope;
        let prefers = (parked.prefer.as_deref(), scope);
        self.preferring.link(prefers, seq, id);
        let slot = QueueSlot::classify(scope);
        match slot {
            QueueSlot::Broad => (slot, link_opt_tail(&mut self.broad, id)),
            QueueSlot::Auto => (slot, link_opt_tail(&mut self.auto, id)),
            QueueSlot::Named => (slot, self.link_named_tail(scope, id)),
        }
    }

    fn link_named_tail(&mut self, scope: &PartitionScope, id: usize) -> Option<usize> {
        let Some(name) = QueueSlot::named_key(scope) else {
            return link_opt_tail(&mut self.broad, id);
        };
        if let Some(queue) = self.named.get_mut(name) {
            let old_tail = queue.tail;
            queue.tail = id;
            return Some(old_tail);
        }
        self.named
            .insert(name.to_vec(), Queue { head: id, tail: id });
        None
    }

    pub(super) fn unlink(&mut self, slot: QueueSlot, entry: &Entry) {
        let (parked, prev, next) = (&entry.parked, entry.prev, entry.next);
        let prefers = (parked.prefer.as_deref(), &parked.scope);
        self.preferring.unlink(prefers, entry.seq);
        match slot {
            QueueSlot::Broad => update_opt_queue(&mut self.broad, prev, next),
            QueueSlot::Auto => update_opt_queue(&mut self.auto, prev, next),
            QueueSlot::Named => self.unlink_named(&parked.scope, prev, next),
        }
    }

    fn unlink_named(&mut self, scope: &PartitionScope, prev: Option<usize>, next: Option<usize>) {
        let Some(name) = QueueSlot::named_key(scope) else {
            return;
        };
        match (prev, next) {
            (None, None) => {
                self.named.remove(name);
            }
            (None, Some(next)) => {
                if let Some(queue) = self.named.get_mut(name) {
                    queue.head = next;
                }
            }
            (Some(prev), None) => {
                if let Some(queue) = self.named.get_mut(name) {
                    queue.tail = prev;
                }
            }
            (Some(_), Some(_)) => {}
        }
    }

    /// Visits the head of each sub-queue compatible with `scope` for due-timer
    /// handoff, stopping as soon as `visit` returns `ControlFlow::Break`.
    pub(super) fn visit_due_heads(
        &self,
        scope: &PartitionScope,
        mut visit: impl FnMut(usize) -> ControlFlow<Option<usize>>,
    ) -> Option<usize> {
        if let Some(q) = self.broad
            && let ControlFlow::Break(found) = visit(q.head)
        {
            return found;
        }
        match QueueSlot::classify(scope) {
            QueueSlot::Auto => break_value(self.auto.map(|q| visit(q.head))),
            QueueSlot::Named => {
                let head = QueueSlot::named_key(scope)
                    .and_then(|name| self.named.get(name))
                    .map(|q| q.head);
                break_value(head.map(visit))
            }
            QueueSlot::Broad => self.visit_broad_due_heads(visit),
        }
    }

    fn visit_broad_due_heads(
        &self,
        mut visit: impl FnMut(usize) -> ControlFlow<Option<usize>>,
    ) -> Option<usize> {
        if let Some(q) = self.auto
            && let ControlFlow::Break(found) = visit(q.head)
        {
            return found;
        }
        for q in self.named.values() {
            if let ControlFlow::Break(found) = visit(q.head) {
                return found;
            }
        }
        None
    }
}

fn link_opt_tail(target: &mut Option<Queue>, id: usize) -> Option<usize> {
    if let Some(queue) = target {
        let old_tail = queue.tail;
        queue.tail = id;
        Some(old_tail)
    } else {
        *target = Some(Queue { head: id, tail: id });
        None
    }
}

fn break_value(flow: Option<ControlFlow<Option<usize>>>) -> Option<usize> {
    match flow {
        Some(ControlFlow::Break(found)) => found,
        _ => None,
    }
}

fn update_opt_queue(queue: &mut Option<Queue>, prev: Option<usize>, next: Option<usize>) {
    match (prev, next) {
        (None, None) => *queue = None,
        (None, Some(next)) => {
            if let Some(q) = queue.as_mut() {
                q.head = next;
            }
        }
        (Some(prev), None) => {
            if let Some(q) = queue.as_mut() {
                q.tail = prev;
            }
        }
        (Some(_), Some(_)) => {}
    }
}
