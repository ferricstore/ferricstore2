//! Whether a connection is set closing, and the task to wake once it is.
//!
//! A reply past a limit sets its connection closing from the thread that
//! made it; the connection's task, which may be waiting for its client,
//! must then wake to end. It leaves its waker here. A waker costs nothing
//! to keep, where a channel for the one message cost every connection half
//! a kilobyte (ADR-039).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::Waker;

#[derive(Default)]
pub(super) struct Closing {
    set: AtomicBool,
    watching: Mutex<Option<Waker>>,
}

impl Closing {
    fn watching(&self) -> MutexGuard<'_, Option<Waker>> {
        self.watching.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn is_set(&self) -> bool {
        self.set.load(Ordering::Acquire)
    }

    /// Sets the connection closing and wakes the task watching for it.
    pub(super) fn set(&self) {
        self.set.store(true, Ordering::Release);
        let watching = self.watching().take();
        if let Some(waker) = watching {
            waker.wake();
        }
    }

    /// Has `waker` woken once the connection is set closing, in place of
    /// the one given before. Whether it is closing already: the flag is
    /// read after the waker is kept, so a close between the two is either
    /// seen here or wakes the task.
    pub(super) fn watch(&self, waker: &Waker) -> bool {
        {
            let mut watching = self.watching();
            if !watching.as_ref().is_some_and(|kept| kept.will_wake(waker)) {
                *watching = Some(waker.clone());
            }
        }
        self.is_set()
    }
}
