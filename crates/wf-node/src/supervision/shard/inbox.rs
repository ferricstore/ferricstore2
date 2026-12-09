//! Lean shard request inbox (`Mutex<VecDeque<Request>> + Condvar`): senders
//! wake the shard thread only when `parked == true` (avoiding kernel signal
//! traps on busy/coalesced arrivals), and the shard drains up to a full round
//! in a single lock acquisition.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::Duration;

use super::Request;

/// Outcome of waiting for a shard round's batch of requests.
pub(super) enum RecvStatus {
    /// One or more requests were appended into the caller's batch buffer.
    Batch,
    /// The idle timeout elapsed with no pending requests.
    Timeout,
    /// The sender side closed and every queued request has been drained.
    Disconnected,
}

struct InboxState {
    queue: VecDeque<Request>,
    parked: bool,
    closed: bool,
}

struct Shared {
    state: Mutex<InboxState>,
    wake: Condvar,
}

/// Sending half owned by [`crate::composition::router::Router`].
pub(crate) struct ShardSender {
    shared: Arc<Shared>,
}

/// Receiving half owned by one shard thread.
pub(crate) struct ShardReceiver {
    shared: Arc<Shared>,
}

/// Creates a paired shard inbox sender and receiver.
pub(crate) fn channel() -> (ShardSender, ShardReceiver) {
    let shared = Arc::new(Shared {
        state: Mutex::new(InboxState {
            queue: VecDeque::with_capacity(64),
            parked: false,
            closed: false,
        }),
        wake: Condvar::new(),
    });
    (
        ShardSender {
            shared: Arc::clone(&shared),
        },
        ShardReceiver { shared },
    )
}

impl ShardSender {
    /// Enqueues `request` and wakes the shard only if it is currently parked.
    pub(crate) fn send(&self, request: Request) -> Result<(), Request> {
        let mut guard = self
            .shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if guard.closed {
            return Err(request);
        }
        guard.queue.push_back(request);
        let should_wake = guard.parked;
        if should_wake {
            guard.parked = false;
        }
        drop(guard);
        if should_wake {
            self.shared.wake.notify_one();
        }
        Ok(())
    }
}

impl Drop for ShardSender {
    fn drop(&mut self) {
        let mut guard = self
            .shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.closed = true;
        let should_wake = guard.parked;
        if should_wake {
            guard.parked = false;
        }
        drop(guard);
        if should_wake {
            self.shared.wake.notify_one();
        }
    }
}

impl ShardReceiver {
    /// Drains up to `max` queued requests into `out` in a single lock
    /// acquisition, parking for at most `timeout` when the queue is empty.
    pub(super) fn recv_batch(
        &self,
        out: &mut Vec<Request>,
        max: usize,
        timeout: Duration,
    ) -> RecvStatus {
        let mut guard = self
            .shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if guard.queue.is_empty() && !guard.closed {
            guard.parked = true;
            let (next, _) = self
                .shared
                .wake
                .wait_timeout(guard, timeout)
                .unwrap_or_else(PoisonError::into_inner);
            guard = next;
            guard.parked = false;
        }
        if !guard.queue.is_empty() {
            let take = guard.queue.len().min(max);
            out.extend(guard.queue.drain(..take));
            if guard.queue.is_empty() && guard.queue.capacity() > 4096 {
                guard.queue.shrink_to(256);
            }
            return RecvStatus::Batch;
        }
        if guard.closed {
            RecvStatus::Disconnected
        } else {
            RecvStatus::Timeout
        }
    }
}

impl Drop for ShardReceiver {
    fn drop(&mut self) {
        let mut guard = self
            .shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.closed = true;
        let leftover = std::mem::take(&mut guard.queue);
        drop(guard);
        for request in leftover {
            request.fail(wf_application::commands::queue::ServiceError::Unavailable);
        }
    }
}
