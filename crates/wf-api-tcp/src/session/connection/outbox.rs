//! A connection's replies on their way to its writer (ADR-039).
//!
//! A connection's requests are answered on any thread; their reply frames
//! meet here, and the connection's one task takes them to write. Tokio's
//! channel sets 32 slots aside the moment it is made, 3.6 KiB that a
//! connection waiting for its next request, or a worker waiting for a job,
//! never uses. This queue holds nothing while nothing is queued.
//!
//! The senders and the task share one queue behind a lock. The task takes
//! everything queued at once, by swapping in the queue it emptied the time
//! before, so a busy connection allocates nothing here and takes the lock
//! once for a burst of replies, not once for each.

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

use super::Outgoing;

#[cfg(test)]
mod tests;

struct Queue {
    replies: VecDeque<Outgoing>,
    /// The connection's task, while it waits for a reply.
    waiting: Option<Waker>,
    /// Whether the receiver is still there to take replies.
    open: bool,
}

struct Shared {
    queue: Mutex<Queue>,
    senders: AtomicUsize,
}

impl Shared {
    /// The queue. A thread that panicked with the lock leaves the queue
    /// whole, since every change to it is one step.
    fn queue(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wakes the task if it waits.
    fn wake(&self) {
        let waiting = self.queue().waiting.take();
        if let Some(waker) = waiting {
            waker.wake();
        }
    }

    /// With nothing queued: `None` once every sender is gone, since a
    /// sender queues before it goes; until then the task waits, and
    /// `waker` wakes it at the next reply.
    fn wait(&self, queue: &mut Queue, waker: &Waker) -> Poll<Option<Outgoing>> {
        if self.senders.load(Ordering::Acquire) == 0 {
            return Poll::Ready(None);
        }
        let waits = queue
            .waiting
            .as_ref()
            .is_some_and(|kept| kept.will_wake(waker));
        if !waits {
            queue.waiting = Some(waker.clone());
        }
        Poll::Pending
    }
}

/// Makes a connection's reply queue: where replies are sent, and where its
/// task takes them.
pub(in super::super) fn channel() -> (Sender, Receiver) {
    let shared = Arc::new(Shared {
        queue: Mutex::new(Queue {
            replies: VecDeque::new(),
            waiting: None,
            open: true,
        }),
        senders: AtomicUsize::new(1),
    });
    let sender = Sender {
        shared: Arc::clone(&shared),
    };
    let receiver = Receiver {
        shared,
        ready: VecDeque::new(),
    };
    (sender, receiver)
}

/// Where a request's reply, or a frame pushed to the client, is sent.
pub(in super::super) struct Sender {
    shared: Arc<Shared>,
}

impl Sender {
    /// Queues `reply` and wakes the connection's task if it waits.
    ///
    /// # Errors
    /// The reply, once the connection takes no more replies: dropping it
    /// gives back what it holds.
    pub(in super::super) fn send(&self, reply: Outgoing) -> Result<(), Outgoing> {
        let waiting = {
            let mut queue = self.shared.queue();
            if !queue.open {
                return Err(reply);
            }
            queue.replies.push_back(reply);
            queue.waiting.take()
        };
        if let Some(waker) = waiting {
            waker.wake();
        }
        Ok(())
    }
}

impl Clone for Sender {
    fn clone(&self) -> Self {
        self.shared.senders.fetch_add(1, Ordering::Relaxed);
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl Drop for Sender {
    fn drop(&mut self) {
        // With the last sender gone, a task waiting for replies learns
        // that none will come.
        if self.shared.senders.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.shared.wake();
        }
    }
}

/// Nothing is queued.
#[derive(Debug)]
pub(in super::super) struct Empty;

impl fmt::Display for Empty {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("no reply is queued")
    }
}

impl std::error::Error for Empty {}

/// Where the connection's task takes the replies to write.
pub(in super::super) struct Receiver {
    shared: Arc<Shared>,
    /// Replies taken from the shared queue and not yet given out.
    ready: VecDeque<Outgoing>,
}

/// Takes everything queued into the emptied `ready`, which takes its place
/// for the senders to fill. Whether anything was queued.
fn take_queued(queue: &mut Queue, ready: &mut VecDeque<Outgoing>) -> bool {
    if queue.replies.is_empty() {
        return false;
    }
    std::mem::swap(&mut queue.replies, ready);
    true
}

impl Receiver {
    /// The next reply already sent.
    ///
    /// # Errors
    /// [`Empty`] with nothing queued.
    pub(in super::super) fn try_recv(&mut self) -> Result<Outgoing, Empty> {
        if self.ready.is_empty() {
            let mut queue = self.shared.queue();
            if !take_queued(&mut queue, &mut self.ready) {
                return Err(Empty);
            }
        }
        self.ready.pop_front().ok_or(Empty)
    }

    /// The next reply, waking the task once one is sent; `None` once every
    /// sender is gone and nothing is queued.
    pub(in super::super) fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<Outgoing>> {
        if self.ready.is_empty() {
            let mut queue = self.shared.queue();
            if !take_queued(&mut queue, &mut self.ready) {
                return self.shared.wait(&mut queue, cx.waker());
            }
        }
        Poll::Ready(self.ready.pop_front())
    }

    /// The next reply; `None` once every sender is gone.
    #[cfg(test)]
    pub(in super::super) async fn recv(&mut self) -> Option<Outgoing> {
        std::future::poll_fn(|cx| self.poll_recv(cx)).await
    }

    /// Whether a burst of replies left queue memory to give back.
    pub(in super::super) fn has_capacity(&self) -> bool {
        self.ready.capacity() > 0
    }

    /// Gives back the memory a burst of replies grew, keeping what is
    /// still queued.
    pub(in super::super) fn shrink_idle(&mut self) {
        self.ready.shrink_to_fit();
        self.shared.queue().replies.shrink_to_fit();
    }

    /// The bytes both queues hold for replies.
    #[cfg(test)]
    pub(in super::super) fn held_bytes(&self) -> usize {
        let slots = self
            .ready
            .capacity()
            .saturating_add(self.shared.queue().replies.capacity());
        slots.saturating_mul(size_of::<Outgoing>())
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        // Replies nobody will write give back what they hold, and so does
        // the task's waker, outside the lock.
        let (left, waiting) = {
            let mut queue = self.shared.queue();
            queue.open = false;
            (std::mem::take(&mut queue.replies), queue.waiting.take())
        };
        drop(left);
        drop(waiting);
    }
}
