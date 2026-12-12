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
    /// The router dropped its sender and no requests remain.
    Disconnected,
}

struct InboxState {
    queue: VecDeque<Request>,
    closed: bool,
    parked: bool,
    idle_tick: bool,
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
                idle_tick: false,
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
                guard.idle_tick = true;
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

    /// Marks an idle wakeup for a newly arrived cold-writer answer and unparks
    /// the shard if parked; sets `idle_tick` even when mid-round so an ack
    /// sent right before parking is settled immediately instead of waiting for
    /// the next 250 ms idle tick.
    pub(crate) fn wake_cold(&self) {
        let should_wake = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.closed {
                return;
            }
            guard.idle_tick = true;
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
            guard.idle_tick = false;
            take_queue(&mut guard.queue, round, max);
            return Some(RecvOutcome::Requests);
        }
        if guard.closed {
            return Some(RecvOutcome::Disconnected);
        }
        if guard.idle_tick {
            guard.idle_tick = false;
            return Some(RecvOutcome::IdleTick);
        }
        None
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
mod tests {
    use super::*;

    fn dummy_request() -> Request {
        Request::Quiet {
            done: Box::new(|_| {}),
        }
    }

    fn finish_quiet(req: Request) {
        if let Request::Quiet { done } = req {
            done(Ok(()));
        }
    }

    #[test]
    fn fifo_batch_drain_respects_max_and_closes() {
        let inbox = ShardInbox::new();
        let sender = ShardSender::new(Arc::clone(&inbox));
        inbox.bind_current_thread();

        for _ in 0..5 {
            assert!(sender.push(dummy_request(), false).is_ok());
        }
        let mut round = Vec::new();
        assert_eq!(inbox.recv_round(&mut round, 3), RecvOutcome::Requests);
        assert_eq!(round.len(), 3);
        round.clear();
        assert_eq!(inbox.recv_round(&mut round, 3), RecvOutcome::Requests);
        assert_eq!(round.len(), 2);
        round.clear();

        drop(sender);
        assert_eq!(inbox.recv_round(&mut round, 3), RecvOutcome::Disconnected);
    }

    #[test]
    fn deferred_wake_and_idle_tick_unpark_parked_shard() {
        let inbox = ShardInbox::new();
        let sender = ShardSender::new(Arc::clone(&inbox));
        let worker_inbox = Arc::clone(&inbox);
        let handle = std::thread::spawn(move || {
            worker_inbox.bind_current_thread();
            let mut round = Vec::new();
            let first = worker_inbox.recv_round(&mut round, 16);
            let second = worker_inbox.recv_round(&mut round, 16);
            let count = round.len();
            round.clear();
            let third = worker_inbox.recv_round(&mut round, 16);
            (first, second, count, third)
        });

        while !inbox.parked.load(Ordering::Relaxed) {
            std::thread::yield_now();
        }
        inbox.wake_idle();

        while !inbox.parked.load(Ordering::Relaxed) {
            std::thread::yield_now();
        }
        let woke1 = sender.push(dummy_request(), true).ok();
        let woke2 = sender.push(dummy_request(), true).ok();
        assert_eq!(woke1, Some(true));
        assert_eq!(woke2, Some(false));
        sender.unpark();

        while !inbox.parked.load(Ordering::Relaxed) {
            std::thread::yield_now();
        }
        drop(sender);

        let result = handle.join().ok();
        assert_eq!(
            result,
            Some((
                RecvOutcome::IdleTick,
                RecvOutcome::Requests,
                2,
                RecvOutcome::Disconnected
            ))
        );
    }

    #[test]
    fn try_recv_round_never_parks_and_observes_requests_and_close() {
        let inbox = ShardInbox::new();
        let sender = ShardSender::new(Arc::clone(&inbox));
        let mut round = Vec::new();
        assert_eq!(inbox.try_recv_round(&mut round, 16), None);
        assert!(!inbox.parked.load(Ordering::Relaxed));
        assert!(sender.push(dummy_request(), false).is_ok());
        assert_eq!(
            inbox.try_recv_round(&mut round, 16),
            Some(RecvOutcome::Requests)
        );
        assert_eq!(round.len(), 1);
        round.clear();
        drop(sender);
        assert_eq!(
            inbox.try_recv_round(&mut round, 16),
            Some(RecvOutcome::Disconnected)
        );
    }

    #[test]
    fn burst_drain_preserves_strict_fifo_order_and_shrinks_capacity() {
        let inbox = ShardInbox::new();
        let sender = ShardSender::new(Arc::clone(&inbox));
        inbox.bind_current_thread();

        let observed = Arc::new(Mutex::new(Vec::with_capacity(5_000)));
        for seq in 0_usize..5_000 {
            let log = Arc::clone(&observed);
            let req = Request::Quiet {
                done: Box::new(move |_| {
                    log.lock().unwrap_or_else(PoisonError::into_inner).push(seq);
                }),
            };
            assert!(sender.push(req, false).is_ok());
        }

        let mut round = Vec::with_capacity(256);
        let mut drained = 0_usize;
        while drained < 5_000 {
            assert_eq!(inbox.recv_round(&mut round, 256), RecvOutcome::Requests);
            assert!(!round.is_empty() && round.len() <= 256);
            drained = drained.saturating_add(round.len());
            round.drain(..).for_each(finish_quiet);
        }
        assert_eq!(drained, 5_000);
        let got = observed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let expected: Vec<usize> = (0_usize..5_000).collect();
        assert_eq!(got, expected);

        let capacity = inbox
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .queue
            .capacity();
        assert!(
            capacity <= 512,
            "expected VecDeque capacity to shrink after draining burst, got {capacity}"
        );
    }
}
