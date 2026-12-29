//! What a group's shards proposed and the group has not committed (ADR-055).
//! A shard proposes as fast as it applies, and the group commits as fast as
//! its slowest disk of a majority: the rounds between them are in memory. A
//! shard takes no more requests while they are too many, and those that wait
//! for it count towards its backlog limit (ADR-017), as on a node of its own
//! whose log has too much to write.

use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::Duration;

/// The bytes proposed and not committed, of all the shards of a member.
pub(crate) struct Backlog {
    most: usize,
    bytes: Mutex<usize>,
    freed: Condvar,
}

/// One proposal's part of a [`Backlog`], until its outcome is known or nobody
/// waits for that any more.
pub(crate) struct Proposed {
    backlog: Arc<Backlog>,
    bytes: usize,
}

impl Backlog {
    /// One of at most about `most` bytes.
    pub(crate) fn new(most: usize) -> Arc<Self> {
        Arc::new(Self {
            most,
            bytes: Mutex::new(0),
            freed: Condvar::new(),
        })
    }

    /// Notes a proposal of `bytes`.
    pub(crate) fn add(self: &Arc<Self>, bytes: usize) -> Proposed {
        let mut held = self.bytes.lock().unwrap_or_else(PoisonError::into_inner);
        *held = held.saturating_add(bytes);
        drop(held);
        Proposed {
            backlog: Arc::clone(self),
            bytes,
        }
    }

    /// The bytes proposed and not committed now.
    pub(crate) fn bytes(&self) -> u64 {
        let held = self.bytes.lock().unwrap_or_else(PoisonError::into_inner);
        u64::try_from(*held).unwrap_or(u64::MAX)
    }

    /// Waits until there is room, for at most `limit`: a shard also has to
    /// answer its member, which stops on its own once it lost its group.
    pub(super) fn wait(&self, limit: Duration) {
        let held = self.bytes.lock().unwrap_or_else(PoisonError::into_inner);
        drop(
            self.freed
                .wait_timeout_while(held, limit, |bytes| *bytes >= self.most),
        );
    }
}

impl Drop for Proposed {
    fn drop(&mut self) {
        let backlog = &self.backlog;
        let mut held = backlog.bytes.lock().unwrap_or_else(PoisonError::into_inner);
        *held = held.saturating_sub(self.bytes);
        drop(held);
        backlog.freed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LONG: Duration = Duration::from_secs(20);

    #[test]
    fn a_full_backlog_waits_until_a_proposal_is_answered_or_dropped() {
        let backlog = Backlog::new(100);
        backlog.wait(LONG);
        let first = backlog.add(60);
        backlog.wait(LONG);
        let second = backlog.add(60);
        // Full: the wait ends at its limit.
        let begun = std::time::Instant::now();
        backlog.wait(Duration::from_millis(30));
        assert!(begun.elapsed() >= Duration::from_millis(30));
        let waiting = Arc::clone(&backlog);
        let waiter = std::thread::spawn(move || {
            let begun = std::time::Instant::now();
            waiting.wait(LONG);
            begun.elapsed()
        });
        std::thread::sleep(Duration::from_millis(20));
        drop(first);
        assert!(waiter.join().is_ok_and(|waited| waited < LONG));
        drop(second);
        assert_eq!(backlog.bytes.lock().map(|held| *held).ok(), Some(0));
    }
}
