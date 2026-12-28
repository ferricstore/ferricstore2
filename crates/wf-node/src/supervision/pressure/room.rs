//! What the log may still take of the disk (ADR-057).
//!
//! Only a snapshot lets the log go, and it needs room on the disk itself. A
//! log that took that room too would stay for good, and the disk with it. The
//! limits before this one hold back requests by what they bring, and a change
//! logs its Flow whole: many times that. So the shards count what they give
//! the log, and take no change while the next snapshot would have no room.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// No limit.
const NONE: u64 = u64::MAX;

/// What the shards gave the log, and how far that may go.
pub(crate) struct LogRoom {
    /// The bytes they gave it since the node opened.
    given: AtomicU64,
    /// How far that may go before the next snapshot; [`NONE`] while there is
    /// room for both, or no snapshot would let the log go.
    until: AtomicU64,
    /// Whether a snapshot is taken when there is no more.
    freed: AtomicBool,
}

impl Default for LogRoom {
    /// That of a node that takes no snapshots of its own.
    fn default() -> Self {
        Self {
            given: AtomicU64::new(0),
            until: AtomicU64::new(NONE),
            freed: AtomicBool::new(false),
        }
    }
}

impl LogRoom {
    /// The bytes given so far.
    pub(super) fn given(&self) -> u64 {
        self.given.load(Ordering::Relaxed)
    }

    /// Counts `bytes` a shard gives the log.
    pub(crate) fn give(&self, bytes: usize) {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        self.given.fetch_add(bytes, Ordering::Relaxed);
    }

    /// The log may take `room` bytes past the first `given`, or all it likes.
    pub(crate) fn limit(&self, given: u64, room: Option<u64>) {
        let until = room.map_or(NONE, |room| given.saturating_add(room));
        self.until.store(until, Ordering::Relaxed);
    }

    /// The bytes it may still take.
    pub(crate) fn left(&self) -> usize {
        let until = self.until.load(Ordering::Relaxed);
        if until == NONE || !self.freed.load(Ordering::Relaxed) {
            return usize::MAX;
        }
        usize::try_from(until.saturating_sub(self.given())).unwrap_or(usize::MAX)
    }

    /// Whether it may take no more before the next snapshot.
    pub(crate) fn spent(&self) -> bool {
        self.left() == 0
    }

    /// Says whether a snapshot is taken once there is no room: while none
    /// can be, there is nothing to wait for.
    pub(crate) fn freed_by_snapshots(&self, freed: bool) {
        self.freed.store(freed, Ordering::Relaxed);
    }
}
