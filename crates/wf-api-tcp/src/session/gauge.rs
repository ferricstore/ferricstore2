//! How many connections a server holds, for the node's metrics (ADR-051).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::Semaphore;

/// What the listeners count as they take connections.
#[derive(Default)]
pub(super) struct Taking {
    /// Connections taken since the server started; each one's number.
    taken: AtomicU64,
    /// Listeners that wait for a connection. Each already holds the slot the
    /// next one gets.
    waiting: AtomicU64,
}

impl Taking {
    /// The number of a connection just taken, from 1.
    pub(super) fn number(&self) -> u64 {
        self.taken.fetch_add(1, Ordering::Relaxed).saturating_add(1)
    }

    /// A listener with a slot waits for a connection.
    pub(super) fn waits(&self) {
        self.waiting.fetch_add(1, Ordering::Relaxed);
    }

    /// Its wait ended.
    pub(super) fn waited(&self) {
        self.waiting.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Tells how many connections a server holds, and took.
#[derive(Clone)]
pub struct Gauge {
    pub(super) slots: Arc<Semaphore>,
    pub(super) max: u32,
    pub(super) taking: Arc<Taking>,
}

impl Gauge {
    /// Connections open now, those in their TLS handshake too.
    #[must_use]
    pub fn open(&self) -> u64 {
        let free = u64::try_from(self.slots.available_permits()).unwrap_or(u64::MAX);
        u64::from(self.max)
            .saturating_sub(free)
            .saturating_sub(self.taking.waiting.load(Ordering::Relaxed))
    }

    /// The most it holds at once.
    #[must_use]
    pub const fn limit(&self) -> u32 {
        self.max
    }

    /// Connections it took since it started.
    #[must_use]
    pub fn accepted(&self) -> u64 {
        self.taking.taken.load(Ordering::Relaxed)
    }
}
