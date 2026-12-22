//! The backup thread (ADR-049): on a fixed interval it copies what the log
//! gained, and once more when the node has stopped.

use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::Duration;

/// Calls `turn` every `interval` until `stop` is closed or sent to, then
/// once more.
pub(crate) fn run(stop: &Receiver<()>, interval: Duration, mut turn: impl FnMut()) {
    while let Err(RecvTimeoutError::Timeout) = stop.recv_timeout(interval) {
        turn();
    }
    turn();
}
