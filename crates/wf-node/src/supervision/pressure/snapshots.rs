//! Which snapshots the disk of a group's member has room for (ADR-060). One
//! that finds none stops its member (ADR-046).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// What the disk has for them, as of the last look.
pub(super) struct SnapshotRoom {
    /// Whether the node's next one fits.
    next: AtomicBool,
    /// The most bytes of other members' that do.
    others: AtomicU64,
    /// The most that do beside the node's next one.
    beside: AtomicU64,
}

impl Default for SnapshotRoom {
    /// That of a node that does not look.
    fn default() -> Self {
        Self {
            next: AtomicBool::new(true),
            others: AtomicU64::new(u64::MAX),
            beside: AtomicU64::new(u64::MAX),
        }
    }
}

impl SnapshotRoom {
    /// Whether the node's `next` one fits, and with `room` bytes for any, how
    /// many are left once its next one took the `rest` it still takes.
    pub(super) fn is(&self, next: bool, room: u64, rest: u64) {
        self.next.store(next, Ordering::Relaxed);
        self.others.store(room, Ordering::Relaxed);
        let beside = room.saturating_sub(rest);
        self.beside.store(beside, Ordering::Relaxed);
    }

    /// Whether `others` bytes of other members' fit, and beside them the
    /// node's next one when `own`.
    pub(super) fn fits(&self, others: u64, own: bool) -> bool {
        let room = match (own, others) {
            (true, 0) => return self.next.load(Ordering::Relaxed),
            (true, _) => &self.beside,
            (false, _) => &self.others,
        };
        others <= room.load(Ordering::Relaxed)
    }
}
