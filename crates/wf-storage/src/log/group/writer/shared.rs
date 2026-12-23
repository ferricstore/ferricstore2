//! Shared queue and durability state between appenders, waiters and the
//! group log writer thread.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};

use super::super::GroupLogError;
use super::super::positions::Positions;
use super::super::record::Batch;
use super::super::timing::Timing;

/// One queued request, handled in sequence order.
pub(in super::super) enum Item {
    Batch(Batch),
    Rotate,
    RemoveBefore(u64),
}

impl Item {
    /// Record bytes it adds to the queue, with each record's length prefix.
    fn bytes(&self) -> usize {
        match self {
            Self::Batch(records) => records.queued_bytes(),
            Self::Rotate | Self::RemoveBefore(_) => 0,
        }
    }
}

struct Queue {
    items: Vec<(u64, Item)>,
    /// Record bytes of the queued items.
    bytes: usize,
    last: u64,
    closing: bool,
    /// Whether the writer thread is parked on `queued`.
    writer_waiting: bool,
    /// Appenders currently parked on `drained` for `max_queued_bytes`.
    drain_waiters: usize,
}

pub(super) struct Durable {
    through: u64,
    /// The current segment and the length of its synced blocks (ADR-049).
    end: (u64, u64),
    failed: Option<GroupLogError>,
    /// Threads currently parked on `durable_changed`.
    waiters: usize,
    /// Results of rotations (the new segment) and removals, by sequence.
    outcomes: BTreeMap<u64, Result<u64, GroupLogError>>,
}

/// State shared by appenders, waiters and the writer.
pub(in super::super) struct Shared {
    queue: Mutex<Queue>,
    queued: Condvar,
    /// Signalled when the writer takes the queue, the log closes or fails.
    drained: Condvar,
    max_queued_bytes: usize,
    durable: Mutex<Durable>,
    durable_changed: Condvar,
    /// Lock-free mirror of `durable.through` for fast-path durability checks.
    durable_through: AtomicU64,
    /// Lock-free mirror of `durable.failed.is_some()` for healthy `enqueue`.
    failed: AtomicBool,
    pub(super) syncs: AtomicU64,
    /// What the writer counts for the metrics (ADR-051).
    pub(in super::super) timing: Timing,
    /// The segment appends go to.
    pub(super) segment: AtomicU64,
    /// Closed for good: the writer touches the segments no more.
    closed: AtomicBool,
    /// Where batches went, for an owner that asks (ADR-024).
    pub(in super::super) positions: Positions,
}

/// Critical sections only move values, so a poisoned lock still holds
/// consistent state.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Shared {
    pub(in super::super) fn new(end: (u64, u64), max_queued_bytes: usize) -> Self {
        Self {
            queue: Mutex::new(Queue {
                items: Vec::new(),
                bytes: 0,
                last: 0,
                closing: false,
                writer_waiting: false,
                drain_waiters: 0,
            }),
            queued: Condvar::new(),
            drained: Condvar::new(),
            max_queued_bytes,
            durable: Mutex::new(Durable {
                through: 0,
                end,
                failed: None,
                waiters: 0,
                outcomes: BTreeMap::new(),
            }),
            durable_changed: Condvar::new(),
            durable_through: AtomicU64::new(0),
            failed: AtomicBool::new(false),
            syncs: AtomicU64::new(0),
            timing: Timing::default(),
            segment: AtomicU64::new(end.0),
            closed: AtomicBool::new(false),
            positions: Positions::default(),
        }
    }

    pub(in super::super) fn enqueue(&self, item: Item) -> Result<u64, GroupLogError> {
        let size = item.bytes();
        let mut queue = lock(&self.queue);
        loop {
            if queue.closing {
                return Err(GroupLogError::Closed);
            }
            if self.failed.load(Ordering::Acquire) {
                return Err(lock(&self.durable)
                    .failed
                    .unwrap_or(GroupLogError::Uncertain));
            }
            if size == 0 || queue.bytes < self.max_queued_bytes.max(1) {
                break;
            }
            queue.drain_waiters = queue.drain_waiters.saturating_add(1);
            queue = self
                .drained
                .wait(queue)
                .unwrap_or_else(PoisonError::into_inner);
            queue.drain_waiters = queue.drain_waiters.saturating_sub(1);
        }
        queue.bytes = queue.bytes.saturating_add(size);
        let sequence = queue
            .last
            .checked_add(1)
            .ok_or(GroupLogError::Unavailable)?;
        queue.last = sequence;
        queue.items.push((sequence, item));
        let wake = queue.writer_waiting;
        queue.writer_waiting = false;
        drop(queue);
        if wake {
            self.queued.notify_one();
        }
        Ok(sequence)
    }

    /// The last sequence queued.
    pub(in super::super) fn last(&self) -> u64 {
        lock(&self.queue).last
    }

    pub(in super::super) fn wait(&self, sequence: u64) -> Result<(), GroupLogError> {
        if self.durable_through.load(Ordering::Acquire) >= sequence {
            return Ok(());
        }
        self.wait_locked(sequence).map(drop)
    }

    pub(in super::super) fn durable_through(&self) -> u64 {
        self.durable_through.load(Ordering::Acquire)
    }

    /// Waits for a rotation or removal and returns its result.
    pub(in super::super) fn outcome(&self, sequence: u64) -> Result<u64, GroupLogError> {
        let mut durable = self.wait_locked(sequence)?;
        durable
            .outcomes
            .remove(&sequence)
            .unwrap_or(Err(GroupLogError::Unavailable))
    }

    fn wait_locked(&self, sequence: u64) -> Result<MutexGuard<'_, Durable>, GroupLogError> {
        let mut durable = lock(&self.durable);
        loop {
            if durable.through >= sequence {
                return Ok(durable);
            }
            if let Some(failure) = durable.failed {
                return Err(failure);
            }
            durable.waiters = durable.waiters.saturating_add(1);
            durable = self
                .durable_changed
                .wait(durable)
                .unwrap_or_else(PoisonError::into_inner);
            durable.waiters = durable.waiters.saturating_sub(1);
        }
    }

    /// Lets the writer handle what is queued, then stop.
    pub(in super::super) fn finish(&self) {
        lock(&self.queue).closing = true;
        self.queued.notify_one();
        self.drained.notify_all();
    }

    /// Closes the log for good: what is queued is dropped unwritten, every
    /// appender and waiter not yet answered is refused, and the writer
    /// stops before its next step.
    pub(in super::super) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let mut queue = lock(&self.queue);
        queue.closing = true;
        queue.items.clear();
        queue.bytes = 0;
        drop(queue);
        self.fail(GroupLogError::Closed);
        self.queued.notify_one();
    }

    pub(in super::super) fn closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Refuses a step of the writer once the log is closed.
    pub(super) fn open(&self) -> Result<(), GroupLogError> {
        if self.closed() {
            return Err(GroupLogError::Closed);
        }
        Ok(())
    }

    pub(in super::super) fn syncs(&self) -> u64 {
        self.syncs.load(Ordering::Relaxed)
    }

    /// Whether a failure or the close refuses every write.
    pub(in super::super) fn has_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    /// Record bytes that wait for the writer.
    pub(in super::super) fn queued_bytes(&self) -> usize {
        lock(&self.queue).bytes
    }

    pub(in super::super) fn segment(&self) -> u64 {
        self.segment.load(Ordering::Relaxed)
    }

    pub(in super::super) fn end(&self) -> (u64, u64) {
        lock(&self.durable).end
    }

    /// Notes that `segment` is durable up to `length`.
    pub(super) fn reached(&self, segment: u64, length: u64) {
        lock(&self.durable).end = (segment, length);
    }

    /// Waits for queued items, swapping them into `into`; returns whether
    /// the log is closing.
    pub(super) fn take(&self, into: &mut Vec<(u64, Item)>) -> bool {
        into.clear();
        let mut queue = lock(&self.queue);
        while queue.items.is_empty() && !queue.closing {
            queue.writer_waiting = true;
            queue = self
                .queued
                .wait(queue)
                .unwrap_or_else(PoisonError::into_inner);
        }
        queue.writer_waiting = false;
        queue.bytes = 0;
        std::mem::swap(&mut queue.items, into);
        let wake_drainers = queue.drain_waiters > 0;
        let closing = queue.closing;
        drop(queue);
        if wake_drainers {
            self.drained.notify_all();
        }
        closing
    }

    pub(super) fn publish(
        &self,
        through: u64,
        end: (u64, u64),
        outcome: Option<Result<u64, GroupLogError>>,
    ) {
        let mut durable = lock(&self.durable);
        durable.through = through;
        durable.end = end;
        if let Some(outcome) = outcome {
            durable.outcomes.insert(through, outcome);
        }
        self.durable_through.store(through, Ordering::Release);
        let wake = durable.waiters > 0;
        drop(durable);
        if wake {
            self.durable_changed.notify_all();
        }
    }

    /// Publishes the first failure; a later one (the close after a failed
    /// write) leaves it.
    pub(super) fn fail(&self, failure: GroupLogError) {
        let mut durable = lock(&self.durable);
        if durable.failed.is_none() {
            durable.failed = Some(failure);
        }
        self.failed.store(true, Ordering::Release);
        let wake = durable.waiters > 0;
        drop(durable);
        if wake {
            self.durable_changed.notify_all();
        }
        // Taking the queue lock orders this after any appender's check, so a
        // waiting appender sees the failure.
        let wake_drainers = lock(&self.queue).drain_waiters > 0;
        if wake_drainers {
            self.drained.notify_all();
        }
    }
}
