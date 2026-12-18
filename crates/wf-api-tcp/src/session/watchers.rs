//! The tasks to wake when something every connection watches changes: its
//! server tells clients to go (ADR-033), or the users change (ADR-030).
//!
//! A connection's task leaves its waker here once and, when it wakes, looks
//! at what changed. A future of its own for each thing it watched cost
//! every connection half a kilobyte (ADR-039).

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Waker;

#[cfg(test)]
mod tests;

/// How many tasks are woken between two looks at the list, so a connection
/// that opens or ends meanwhile does not wait for all of them.
const AT_ONCE: usize = 256;

/// Every connection's task, to wake at a change.
#[derive(Default)]
pub(super) struct Watchers {
    kept: Mutex<Kept>,
}

#[derive(Default)]
struct Kept {
    wakers: BTreeMap<u64, Waker>,
    /// The next place given. A place is never given twice, so a wake that
    /// goes through them in order passes each task once.
    next: u64,
}

impl Watchers {
    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wakes every task that watches. One that starts to watch meanwhile
    /// may be woken or not: it looks at what changed once it watches. No
    /// lock is held while a task is woken.
    pub(super) fn wake(&self) {
        let mut after = None;
        loop {
            let some = self.some_after(after);
            let Some((last, _)) = some.last() else {
                return;
            };
            after = Some(*last);
            for (_, waker) in some {
                waker.wake();
            }
        }
    }

    /// The next tasks past the place `after`, in the order of their places.
    fn some_after(&self, after: Option<u64>) -> Vec<(u64, Waker)> {
        let from = after.map_or(Bound::Unbounded, Bound::Excluded);
        self.kept()
            .wakers
            .range((from, Bound::Unbounded))
            .take(AT_ONCE)
            .map(|(place, waker)| (*place, waker.clone()))
            .collect()
    }

    /// How many tasks watch.
    #[cfg(test)]
    fn watching(&self) -> usize {
        self.kept().wakers.len()
    }
}

/// One connection's place among the watchers, given up when it drops.
pub(super) struct Watching {
    watchers: Arc<Watchers>,
    place: Option<u64>,
}

impl Watching {
    pub(super) const fn new(watchers: Arc<Watchers>) -> Self {
        Self {
            watchers,
            place: None,
        }
    }

    /// Has `waker` woken at every change from now on, in place of the one
    /// kept before.
    pub(super) fn keep(&mut self, waker: &Waker) {
        let before = {
            let mut kept = self.watchers.kept();
            let place = self.place.unwrap_or(kept.next);
            if self.place.is_none() {
                kept.next = place.saturating_add(1);
                self.place = Some(place);
            }
            kept.wakers.insert(place, waker.clone())
        };
        // Dropped outside the lock, as any waker is woken.
        drop(before);
    }
}

impl Drop for Watching {
    fn drop(&mut self) {
        if let Some(place) = self.place {
            let gone = self.watchers.kept().wakers.remove(&place);
            drop(gone);
        }
    }
}
