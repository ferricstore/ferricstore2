//! Per-shard request inbox using `std::thread::park` / `Thread::unpark`
//! (Mach `dispatch_semaphore` on macOS, futex on Linux) with zero `Condvar`,
//! zero busy-spin, O(max) `VecDeque` head-drain, timer-free parking, and
//! deferred wakeup coalescing across pipelined frames.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::thread::Thread;

use super::Request;

/// What [`ShardInbox::recv_round`] returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecvOutcome {
    /// One or more requests were moved into `round`.
    Requests,
    /// An idle sweep tick fired while the queue was empty.
    IdleTick,
    /// A cold-writer completion woke the shard to settle cold stubs without
    /// triggering idle compaction.
    ColdWake,
    /// The router dropped its sender and no requests remain.
    Disconnected,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PendingWake {
    None,
    Cold,
    Idle,
}

struct InboxState {
    queue: VecDeque<Request>,
    closed: bool,
    parked: bool,
    wake: PendingWake,
}

/// Shared inbox between the router, the shard thread, and the waiter thread's
/// periodic idle-sweep ticker.
pub(crate) struct ShardInbox {
    state: Mutex<InboxState>,
    /// Lock-free mirror of `state.parked` so the idle ticker skips busy shards
    /// without touching the mutex.
    parked: AtomicBool,
    /// The shard thread's handle, bound once before the first park.
    thread: OnceLock<Thread>,
}

fn take_queue(queue: &mut VecDeque<Request>, round: &mut Vec<Request>, max: usize) {
    let take = queue.len().min(max);
    round.extend(queue.drain(..take));
    if queue.is_empty() && queue.capacity() > 4_096 {
        queue.shrink_to(256);
    }
}

impl ShardInbox {
    /// Creates an empty open inbox pre-sized for a typical round.
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(InboxState {
                queue: VecDeque::with_capacity(64),
                closed: false,
                parked: false,
                wake: PendingWake::None,
            }),
            parked: AtomicBool::new(false),
            thread: OnceLock::new(),
        })
    }

    /// Binds the calling shard thread so producers can unpark it.
    pub(crate) fn bind_current_thread(&self) {
        let _bound = self.thread.set(std::thread::current());
    }

    /// Enqueues `request`. When `defer_wake` is `true`, returns `Ok(true)` if
    /// the caller must call [`Self::unpark`] when flushing its batch; when
    /// `defer_wake` is `false`, unparks immediately if the shard was parked.
    pub(crate) fn push(&self, request: Request, defer_wake: bool) -> Result<bool, Request> {
        let should_wake = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.closed {
                return Err(request);
            }
            guard.queue.push_back(request);
            if guard.parked {
                guard.parked = false;
                self.parked.store(false, Ordering::Relaxed);
                true
            } else {
                false
            }
        };
        if should_wake && !defer_wake {
            self.unpark();
            return Ok(false);
        }
        Ok(should_wake)
    }

    /// Enqueues a batch of requests for the same shard under a single inbox
    /// lock. On closed inbox returns `Err(())` leaving `requests` untouched so
    /// the caller can fail them.
    pub(crate) fn push_many(
        &self,
        requests: &mut Vec<Request>,
        defer_wake: bool,
    ) -> Result<bool, ()> {
        if requests.is_empty() {
            return Ok(false);
        }
        let should_wake = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.closed {
                return Err(());
            }
            guard.queue.extend(requests.drain(..));
            if guard.parked {
                guard.parked = false;
                self.parked.store(false, Ordering::Relaxed);
                true
            } else {
                false
            }
        };
        if should_wake && !defer_wake {
            self.unpark();
            return Ok(false);
        }
        Ok(should_wake)
    }

    /// Wakes the shard thread if it has bound its handle.
    pub(crate) fn unpark(&self) {
        if let Some(thread) = self.thread.get() {
            thread.unpark();
        }
    }

    /// Wakes a parked idle shard so it can run periodic timeout/retention
    /// sweeps and cold settling without arming per-park kernel timers.
    pub(crate) fn wake_idle(&self) {
        if !self.parked.load(Ordering::Relaxed) {
            return;
        }
        let should_wake = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if !guard.closed && guard.parked && guard.queue.is_empty() {
                guard.parked = false;
                guard.wake = PendingWake::Idle;
                self.parked.store(false, Ordering::Relaxed);
                true
            } else {
                false
            }
        };
        if should_wake {
            self.unpark();
        }
    }

    /// Marks a cold-settle wakeup for a newly arrived cold-writer answer and
    /// unparks the shard if parked; sets `Cold` even when mid-round so an ack
    /// sent right before parking is settled immediately without running idle
    /// compaction (`upkeep`).
    pub(crate) fn wake_cold(&self) {
        let should_wake = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.closed {
                return;
            }
            if guard.wake == PendingWake::None {
                guard.wake = PendingWake::Cold;
            }
            if guard.parked {
                guard.parked = false;
                self.parked.store(false, Ordering::Relaxed);
                true
            } else {
                false
            }
        };
        if should_wake {
            self.unpark();
        }
    }

    /// Closes the inbox permanently and wakes the shard thread to drain any
    /// remaining requests and exit.
    pub(crate) fn close(&self) {
        {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            guard.closed = true;
            guard.parked = false;
            self.parked.store(false, Ordering::Relaxed);
        }
        self.unpark();
    }

    fn take_ready(
        guard: &mut InboxState,
        round: &mut Vec<Request>,
        max: usize,
    ) -> Option<RecvOutcome> {
        if !guard.queue.is_empty() {
            guard.wake = PendingWake::None;
            take_queue(&mut guard.queue, round, max);
            return Some(RecvOutcome::Requests);
        }
        if guard.closed {
            return Some(RecvOutcome::Disconnected);
        }
        match std::mem::replace(&mut guard.wake, PendingWake::None) {
            PendingWake::Idle => Some(RecvOutcome::IdleTick),
            PendingWake::Cold => Some(RecvOutcome::ColdWake),
            PendingWake::None => None,
        }
    }

    /// Takes up to `max` queued requests, or marks the thread parked.
    fn try_take(&self, round: &mut Vec<Request>, max: usize) -> Option<RecvOutcome> {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(outcome) = Self::take_ready(&mut guard, round, max) {
            return Some(outcome);
        }
        guard.parked = true;
        self.parked.store(true, Ordering::Relaxed);
        None
    }

    /// Takes up to `max` queued requests without parking when idle.
    pub(crate) fn try_recv_round(
        &self,
        round: &mut Vec<Request>,
        max: usize,
    ) -> Option<RecvOutcome> {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        Self::take_ready(&mut guard, round, max)
    }

    /// Receives up to `max` queued requests into `round` via O(max) head-drain
    /// (without shifting remaining burst items), or parks timer-free until
    /// requests, an idle tick, or shutdown arrive.
    pub(crate) fn recv_round(&self, round: &mut Vec<Request>, max: usize) -> RecvOutcome {
        loop {
            if let Some(outcome) = self.try_take(round, max) {
                return outcome;
            }
            std::thread::park();
        }
    }
}

/// Owned sending side of a shard's inbox; dropping it closes the inbox so the
/// shard thread exits cleanly.
pub(crate) struct ShardSender {
    inbox: Arc<ShardInbox>,
}

impl ShardSender {
    pub(crate) const fn new(inbox: Arc<ShardInbox>) -> Self {
        Self { inbox }
    }

    pub(crate) fn push(&self, request: Request, defer_wake: bool) -> Result<bool, Request> {
        self.inbox.push(request, defer_wake)
    }

    pub(crate) fn push_many(
        &self,
        requests: &mut Vec<Request>,
        defer_wake: bool,
    ) -> Result<bool, ()> {
        self.inbox.push_many(requests, defer_wake)
    }

    pub(crate) fn unpark(&self) {
        self.inbox.unpark();
    }
}

impl Drop for ShardSender {
    fn drop(&mut self) {
        self.inbox.close();
    }
}

#[cfg(test)]
mod tests;
