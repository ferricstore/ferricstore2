//! Committed entries reach the bridge one index after another, the first
//! one after the applied position (ADR-018). `OpenRaft` hands `apply` a
//! batch's entries read from the log and reports the batch applied up to
//! its last index whatever the stream held (it checks that it reached the
//! last index in debug builds only), so a stream that skips an entry, or
//! one that ended before its batch did, would advance the member past
//! entries it never took. The bridge refuses it instead: `apply` commits
//! the position of the last entry before the gap and returns the error, and
//! the member stops with a storage error.

#[cfg(test)]
mod tests;

use std::io;

use super::{Bridge, PoisonError};

/// The index the last entry taken had, and what may follow it.
pub(super) struct Contiguity {
    /// The last index taken or applied; any first index is taken when none
    /// was (a bridge that applied nothing starts after a snapshot, or at the
    /// log's start).
    last: Option<u64>,
}

impl Contiguity {
    /// Takes entry `index` if it follows the last one taken.
    ///
    /// # Errors
    /// An entry that does not follow it: entries are missing.
    pub(super) fn take(&mut self, index: u64) -> io::Result<()> {
        if let Some(last) = self.last
            && last.checked_add(1) != Some(index)
        {
            return Err(io::Error::other(format!(
                "committed entry {index} does not follow entry {last}: entries are missing"
            )));
        }
        self.last = Some(index);
        Ok(())
    }
}

impl Bridge {
    /// The entries a batch may hold: those after the applied position.
    pub(super) fn contiguity(&self) -> Contiguity {
        let applied = self.position.lock().unwrap_or_else(PoisonError::into_inner);
        Contiguity {
            last: applied.0.as_ref().map(|log_id| log_id.index),
        }
    }
}
