//! When a snapshot is tried: once the log moved far enough, and, after a
//! failure, no sooner than a wait that doubles with each one in a row.

use std::sync::{PoisonError, Weak};
use std::time::{Duration, Instant};

use super::Snapshots;
use crate::composition::router::Router;

/// The longest wait after failed snapshots. A failed attempt rotates the log
/// and leaves a segment that stays until a snapshot is taken; when only the
/// directory sync failed it also leaves a full snapshot file, so a
/// persistent fault must not be retried at the check interval.
pub(super) const LONGEST_WAIT: Duration = Duration::from_secs(60);

/// How long failed snapshots make the next wait.
#[derive(Debug, Default)]
pub(crate) struct Backoff {
    /// Failures in a row.
    failures: u32,
    /// Not before this.
    until: Option<Instant>,
    /// Incremented on every successful snapshot so a concurrent stale failure
    /// cannot overwrite a newer `succeeded()` reset.
    generation: u64,
}

impl Backoff {
    /// Whether an attempt may be made at `now`.
    pub(crate) fn ready(&self, now: Instant) -> bool {
        self.until.is_none_or(|until| now >= until)
    }

    /// Returns the current generation when an attempt may be made at `now`.
    pub(super) fn ready_at(&self, now: Instant) -> Option<u64> {
        self.ready(now).then_some(self.generation)
    }

    /// Notes a failure at `now`; returns the wait before the next attempt:
    /// `first`, doubled for each failure in a row since the first, and never
    /// more than [`LONGEST_WAIT`].
    pub(crate) fn failed(&mut self, now: Instant, first: Duration) -> Duration {
        self.failures = self.failures.saturating_add(1);
        let doublings = self.failures.saturating_sub(1).min(16);
        let wait = first
            .saturating_mul(2_u32.saturating_pow(doublings))
            .min(LONGEST_WAIT);
        self.until = now.checked_add(wait);
        wait
    }

    /// Notes a failure only if no newer snapshot succeeded since `generation`.
    pub(super) fn failed_if(
        &mut self,
        generation: u64,
        now: Instant,
        first: Duration,
    ) -> Option<Duration> {
        (self.generation == generation).then(|| self.failed(now, first))
    }

    /// Notes a snapshot taken: the next failure waits `first` again.
    pub(crate) fn succeeded(&mut self) {
        self.failures = 0;
        self.until = None;
        self.generation = self.generation.wrapping_add(1);
    }
}

impl Snapshots {
    /// Whether the log moved `every` segments past the last snapshot.
    fn due(&self) -> bool {
        let progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
        self.every > 0 && self.log.current_segment() >= progress.base.saturating_add(self.every)
    }

    /// Takes a snapshot when one is due, the wait after the last failures is
    /// over and the node still runs; `check` is how often this is asked.
    pub(crate) fn check(&self, router: &Weak<Router>, check: Duration) {
        if !self.due() {
            return;
        }
        let now = Instant::now();
        let Some(generation) = self
            .backoff
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .ready_at(now)
        else {
            return;
        };
        let Some(router) = router.upgrade() else {
            return;
        };
        // A failed attempt rotated the log and moved nothing else; the
        // next one is after a wait that grows with the failures in a row.
        match self.take(&router) {
            Ok(id) => tracing::info!("snapshot {id} taken"),
            Err(error) => {
                let wait = self
                    .backoff
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .failed_if(generation, Instant::now(), check);
                if let Some(wait) = wait {
                    tracing::warn!("a snapshot failed: {error}; the next try is in {wait:?}");
                } else {
                    tracing::warn!("a snapshot failed: {error}");
                }
            }
        }
    }

    /// A snapshot is in place, taken by the thread or asked for: the next
    /// failure waits `first` again.
    pub(super) fn reset_waits(&self) {
        self.backoff
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .succeeded();
    }
}

#[cfg(test)]
mod tests;
