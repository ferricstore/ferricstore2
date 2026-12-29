//! What a connection waits by while it waits for a request.

use std::time::Duration;

use tokio::time::Instant as TokioInstant;

use super::super::super::budget::ConnBudget;
use super::idle::IDLE_SHRINK_DELAY;

/// What a connection holds beside its reader's buffers that it gives back
/// while it waits for a request.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in super::super) enum Spare {
    /// Nothing.
    None,
    /// What a reply or two left behind.
    Small,
    /// What a burst grew.
    Grown,
}

/// How long a connection waits for a request, and for what else.
pub(in super::super) struct Waits<'a> {
    /// The idle timeout.
    pub(in super::super) idle: Duration,
    /// Until it gives back what a request left.
    pub(in super::super) shrink: Duration,
    /// Its share of the node's limits.
    pub(in super::super) budget: &'a ConnBudget,
    /// What it could give back beside its reader's buffers.
    pub(in super::super) spare: Spare,
    /// When its login ends (ADR-062).
    pub(in super::super) ends: Option<TokioInstant>,
}

impl Waits<'_> {
    /// Whether the connection's login ended by `now`.
    pub(super) fn over(&self, now: TokioInstant) -> bool {
        self.ends.is_some_and(|ends| now >= ends)
    }
}

/// Computes `(idle_wait, shrink_wait)` from a connection's idle timeout.
pub(super) fn idle_waits(idle: Duration) -> (Duration, Duration) {
    let idle_wait = idle.max(Duration::from_millis(1));
    let shrink_wait = idle_wait.min(IDLE_SHRINK_DELAY);
    (idle_wait, shrink_wait)
}
