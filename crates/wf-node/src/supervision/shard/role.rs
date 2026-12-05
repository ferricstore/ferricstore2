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

    /// A follower's shards serve; a stopping member's never do again.
    pub(crate) fn lead(&self) {
        let _led = self
            .0
            .compare_exchange(FOLLOWER, LEADER, Ordering::AcqRel, Ordering::Acquire);
    }

    pub(crate) fn follow(&self) {
        let _followed =
            self.0
                .compare_exchange(LEADER, FOLLOWER, Ordering::AcqRel, Ordering::Acquire);
    }

    /// The member is stopping: its shards decide no more client requests,
    /// whatever its group's leadership (ADR-034).
    pub(crate) fn stop(&self) {
        self.0.store(STOPPING, Ordering::Release);
    }
}
