//! How many connections the listener holds and how it answered, for the
//! node's metrics (ADR-051).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use hyper::StatusCode;
use tokio::sync::Semaphore;

/// The lowest status, and how many there may be from it on.
const FIRST: u16 = 100;
const STATUSES: usize = 500;

/// What the listener and its requests count.
pub(super) struct Counts {
    /// Connections taken since the server started.
    taken: AtomicU64,
    /// Whether the listener waits for a connection: it already holds the
    /// slot the next one gets.
    waiting: AtomicU64,
    /// Requests answered, by their status from [`FIRST`] on.
    answered: Box<[AtomicU64]>,
}

impl Default for Counts {
    fn default() -> Self {
        Self {
            taken: AtomicU64::new(0),
            waiting: AtomicU64::new(0),
            answered: (0..STATUSES).map(|_| AtomicU64::new(0)).collect(),
        }
    }
}

impl Counts {
    /// A connection was taken.
    pub(super) fn took(&self) {
        self.taken.fetch_add(1, Ordering::Relaxed);
    }

    /// The listener, with a slot, waits for a connection.
    pub(super) fn waits(&self) {
        self.waiting.fetch_add(1, Ordering::Relaxed);
    }

    /// Its wait ended.
    pub(super) fn waited(&self) {
        self.waiting.fetch_sub(1, Ordering::Relaxed);
    }

    /// A request was answered with `status`.
    pub(super) fn answered(&self, status: StatusCode) {
        let at = usize::from(status.as_u16().saturating_sub(FIRST));
        if let Some(count) = self.answered.get(at) {
            count.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Tells how many connections a server holds and took, and how it answered.
#[derive(Clone)]
pub struct Gauge {
    pub(super) slots: Arc<Semaphore>,
    pub(super) max: u32,
    pub(super) counts: Arc<Counts>,
}

impl Gauge {
    /// Connections open now, those in their TLS handshake too.
    #[must_use]
    pub fn open(&self) -> u64 {
        let free = u64::try_from(self.slots.available_permits()).unwrap_or(u64::MAX);
        u64::from(self.max)
            .saturating_sub(free)
            .saturating_sub(self.counts.waiting.load(Ordering::Relaxed))
    }

    /// The most it holds at once.
    #[must_use]
    pub const fn limit(&self) -> u32 {
        self.max
    }

    /// Connections it took since it started.
    #[must_use]
    pub fn accepted(&self) -> u64 {
        self.counts.taken.load(Ordering::Relaxed)
    }

    /// Each status it answered with, and how many requests it did.
    #[must_use]
    pub fn answers(&self) -> Vec<(u16, u64)> {
        let counts = self.counts.answered.iter();
        (FIRST..)
            .zip(counts.map(|count| count.load(Ordering::Relaxed)))
            .filter(|(_, count)| *count > 0)
            .collect()
    }
}
