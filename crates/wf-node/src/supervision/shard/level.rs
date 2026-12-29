//! The node's format level (ADR-047): what its shards may write in the log
//! and in a group's snapshots. Shard 0 decides and holds it, as it does the
//! policies; the shards share the level that is active, which is raised once
//! the record that raises it is durable, so every form of a level comes after
//! that record in the log.

use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};

use wf_consensus::group::{NEWEST, OLDEST};

/// The level the node's shards may write, which only rises.
#[derive(Clone)]
pub(crate) struct Active {
    level: Arc<AtomicU16>,
    /// Whether the node has no group, which decides its level.
    alone: bool,
}

impl Active {
    /// A node with no group: no other member reads what it writes.
    pub(crate) fn alone() -> Self {
        Self {
            level: Arc::new(AtomicU16::new(NEWEST)),
            alone: true,
        }
    }

    /// A group's member, until its log or a snapshot raises it.
    pub(crate) fn grouped() -> Self {
        Self {
            level: Arc::new(AtomicU16::new(OLDEST)),
            alone: false,
        }
    }

    /// Whether the node has no group.
    pub(crate) const fn is_alone(&self) -> bool {
        self.alone
    }

    pub(crate) fn get(&self) -> u16 {
        self.level.load(Ordering::Acquire)
    }

    pub(crate) fn raise(&self, level: u16) {
        self.level.fetch_max(level, Ordering::AcqRel);
    }
}

/// The level as one shard holds it.
#[derive(Clone)]
pub(crate) struct Level {
    /// The level decided, on shard 0: ahead of the active one while the
    /// record that raises it is not durable.
    pub(crate) held: u16,
    pub(crate) active: Active,
    /// The newest level whose forms the shard stored, which the snapshot of
    /// a node without a group names; a group's names the level it writes.
    pub(crate) stored: u16,
    /// Whether the shard's log is to say the level next, and whether it has
    /// since the node opened.
    pub(crate) note: bool,
    pub(crate) noted: bool,
}

impl Level {
    pub(crate) fn of(active: Active) -> Self {
        Self {
            held: active.get(),
            active,
            stored: OLDEST,
            note: false,
            noted: false,
        }
    }
}
