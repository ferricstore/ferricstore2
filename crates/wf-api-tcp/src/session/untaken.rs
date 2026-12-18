//! What a listener does once it could not take a connection (ADR-039).
//!
//! The usual reason is that the node may open no more files: every
//! connection is one, and the operating system's limit is often under
//! `--max-connections`. The listener used to end at the first connection
//! it could not take; the node then kept the clients it had and took no
//! other until it was restarted. It now waits a moment and tries again, so
//! it takes clients as soon as the node can.

use std::future::Future;
use std::io::{Error, ErrorKind};
use std::pin::Pin;
use std::time::Duration;

use tokio::time::Instant;

use super::stop;

/// How long the listener waits before it tries again. Trying at once
/// would fail the same way, as fast as a processor can.
const PAUSE: Duration = Duration::from_millis(100);
/// The least time between two warnings: a node out of open files fails
/// ten times a second for as long as a client waits to be taken.
const WARN_EVERY: Duration = Duration::from_secs(10);

/// The connections a listener could not take.
#[derive(Default)]
pub(super) struct Untaken {
    warned: Option<Instant>,
}

impl Untaken {
    /// Waits as long as `error` asks before the listener tries again;
    /// `false` when the server stops taking connections meanwhile.
    pub(super) async fn wait(
        &mut self,
        error: &Error,
        closing: Pin<&mut impl Future<Output = ()>>,
    ) -> bool {
        let pause = self.pause(error, Instant::now());
        pause.is_zero()
            || stop::until(tokio::time::sleep(pause), closing)
                .await
                .is_some()
    }

    /// How long the listener waits after `error`: no time when it was the
    /// one client's, who left before it was taken.
    fn pause(&mut self, error: &Error, now: Instant) -> Duration {
        let left = matches!(
            error.kind(),
            ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset | ErrorKind::Interrupted
        );
        if left {
            return Duration::ZERO;
        }
        if self.warns(now) {
            tracing::warn!("cannot take a connection: {error}; trying again");
        } else {
            tracing::debug!("cannot take a connection: {error}");
        }
        PAUSE
    }

    /// Whether a failure at `now` is worth a warning: the first is, and
    /// then one every [`WARN_EVERY`].
    fn warns(&mut self, now: Instant) -> bool {
        let quiet = self
            .warned
            .is_some_and(|warned| now.saturating_duration_since(warned) < WARN_EVERY);
        if !quiet {
            self.warned = Some(now);
        }
        !quiet
    }
}

#[cfg(test)]
mod tests;
