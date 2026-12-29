//! What the log may still take of the disk (ADR-057).
//!
//! Only a snapshot lets the log go, and it needs room on the disk itself. A
//! log that took that room too would stay for good, and the disk with it. The
//! limits before this one hold back requests by what they bring, and what a
//! change logs may be more. So the shards count what they give the log, and
//! take no change while the next snapshot would have no room.
//!
//! A group's member counts the entries another one sends it as well, and
//! takes none while they would find no room, on a disk that nothing frees
//! too (ADR-060): a log that cannot be written stops its member, and one that
//! waits catches up. Its own shards go no further either while it leads, nor
//! further than most members' logs can follow.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// No limit.
const NONE: u64 = u64::MAX;

/// What the log was given, and how far that may go.
pub(crate) struct LogRoom {
    /// The bytes it was given since the node opened.
    given: AtomicU64,
    /// How far the shards may go before the next snapshot; [`NONE`] while
    /// there is room for both, or no snapshot would let the log go.
    until: AtomicU64,
    /// Whether a snapshot is taken when there is no more.
    freed: AtomicBool,
    /// How far a member's log may go whoever leads; [`NONE`] on a node of
    /// its own, and while nobody looks at the disk.
    entries: AtomicU64,
    /// How far past that the last entries of another member may reach.
    past: AtomicU64,
    /// How far most members of the group can follow.
    group: AtomicU64,
}

impl Default for LogRoom {
    /// That of a node that takes no snapshots of its own.
    fn default() -> Self {
        Self {
            given: AtomicU64::new(0),
            until: AtomicU64::new(NONE),
            freed: AtomicBool::new(false),
            entries: AtomicU64::new(NONE),
            past: AtomicU64::new(0),
            group: AtomicU64::new(NONE),
        }
    }
}

impl LogRoom {
    /// The bytes given so far.
    pub(super) fn given(&self) -> u64 {
        self.given.load(Ordering::Relaxed)
    }

    /// Counts `bytes` the log is given.
    pub(crate) fn give(&self, bytes: usize) {
        self.count(u64::try_from(bytes).unwrap_or(u64::MAX));
    }

    fn count(&self, bytes: u64) {
        self.given.fetch_add(bytes, Ordering::Relaxed);
    }

    /// The shards may give it `room` bytes past the first `given`, or all
    /// they like.
    pub(crate) fn limit(&self, given: u64, room: Option<u64>) {
        let until = room.map_or(NONE, |room| given.saturating_add(room));
        self.until.store(until, Ordering::Relaxed);
    }

    /// A member's log may take `room` bytes past the first `given`, and the
    /// last entries another one sends `past` more.
    pub(super) fn limit_entries(&self, given: u64, room: u64, past: u64) {
        self.past.store(past, Ordering::Relaxed);
        let until = given.saturating_add(room);
        self.entries.store(until, Ordering::Relaxed);
    }

    /// Most members of the group can follow until it was given `until`.
    pub(super) fn limit_group(&self, until: Option<u64>) {
        self.group.store(until.unwrap_or(NONE), Ordering::Relaxed);
    }

    /// The bytes until `limit`, when it is one.
    fn to(&self, limit: &AtomicU64) -> Option<u64> {
        let until = limit.load(Ordering::Relaxed);
        (until != NONE).then(|| until.saturating_sub(self.given()))
    }

    /// The bytes the shards may still give it.
    pub(crate) fn left(&self) -> usize {
        let left = [self.own(), self.to(&self.group)];
        left.into_iter().flatten().min().map_or(usize::MAX, |left| {
            usize::try_from(left).unwrap_or(usize::MAX)
        })
    }

    /// Those this node's own disk leaves them.
    fn own(&self) -> Option<u64> {
        let freed = self.freed.load(Ordering::Relaxed);
        let own = [self.to(&self.until).filter(|_| freed), self.for_entries()];
        own.into_iter().flatten().min()
    }

    /// Whether this node's own disk leaves them none before the next
    /// snapshot.
    pub(crate) fn spent(&self) -> bool {
        self.own() == Some(0)
    }

    /// The bytes another member's entries may still take.
    pub(super) fn for_entries(&self) -> Option<u64> {
        self.to(&self.entries)
    }

    /// Whether the log takes `bytes` of another member's entries, which are
    /// counted then.
    pub(super) fn take(&self, bytes: u64) -> bool {
        let past = self.past.load(Ordering::Relaxed);
        let takes = self
            .for_entries()
            .is_none_or(|left| left > 0 && bytes <= left.saturating_add(past));
        if takes {
            self.count(bytes);
        }
        takes
    }

    /// Says whether a snapshot is taken once there is no room: while none
    /// can be, there is nothing to wait for.
    pub(crate) fn freed_by_snapshots(&self, freed: bool) {
        self.freed.store(freed, Ordering::Relaxed);
    }
}
