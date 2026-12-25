//! What a node's shards do (ADR-018): a single node decides requests and
//! logs them itself; in a replicated group the leader decides and proposes,
//! and a follower applies the leader's committed rounds, answers reads once
//! the node made sure it is current, and refuses other client requests as
//! not led here. The node's shards share one role. A member told to stop
//! serves no more, even if it is elected again before it stops (ADR-034).

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

const SINGLE: u8 = 0;
const LEADER: u8 = 1;
const FOLLOWER: u8 = 2;
const STOPPING: u8 = 3;
/// A follower whose shards get ready to serve.
const PROMOTING: u8 = 4;

/// The shards' shared role.
#[derive(Clone)]
pub(crate) struct Role(Arc<AtomicU8>);

impl Role {
    /// A node that is not replicated.
    pub(crate) fn single() -> Self {
        Self(Arc::new(AtomicU8::new(SINGLE)))
    }

    /// A group member, following until it is promoted.
    pub(crate) fn follower() -> Self {
        Self(Arc::new(AtomicU8::new(FOLLOWER)))
    }

    /// Whether the shards decide client requests.
    pub(crate) fn serves(&self) -> bool {
        matches!(self.0.load(Ordering::Acquire), SINGLE | LEADER)
    }

    fn change(&self, from: u8, to: u8) -> bool {
        self.0
            .compare_exchange(from, to, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// A follower's shards get ready to serve.
    pub(crate) fn promote(&self) {
        let _promoting = self.change(FOLLOWER, PROMOTING);
    }

    /// The shards that got ready serve, unless the member follows again since;
    /// a stopping member's never do. Returns whether they do.
    pub(crate) fn lead(&self) -> bool {
        self.change(PROMOTING, LEADER)
    }

    /// The member follows. Returns whether it did not: its shards served, or got
    /// ready to.
    pub(crate) fn follow(&self) -> bool {
        // In the order a promotion goes, so that one that ends between the two
        // does not get by.
        self.change(PROMOTING, FOLLOWER) || self.change(LEADER, FOLLOWER)
    }

    /// The member is stopping: its shards decide no more client requests,
    /// whatever its group's leadership (ADR-034).
    pub(crate) fn stop(&self) {
        self.0.store(STOPPING, Ordering::Release);
    }
}
