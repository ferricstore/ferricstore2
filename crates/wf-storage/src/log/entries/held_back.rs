//! What a backup of a group's member asks of its entry log (ADR-052): the log
//! under the entries, copied as bytes, where an entry is in it, where it
//! skipped entries, and that segments not copied yet stay.

use std::sync::Arc;

use super::super::group::GroupLog;
use super::{EntryLog, EntryLogError};

/// Given the segment a purge may remove the log before, the one it does: that
/// or an earlier one.
pub type Floor = Box<dyn Fn(u64) -> u64 + Send + Sync>;

impl EntryLog {
    /// The log under the entries.
    #[must_use]
    pub const fn group_log(&self) -> &Arc<GroupLog> {
        &self.log
    }

    /// Has every later purge ask `floor` before it removes segments; asked
    /// on the notifier thread. Only the first call counts.
    pub fn hold_back(&self, floor: Floor) {
        let _set = self.floor.set(floor);
    }

    /// The segment from which on every entry from `index` on is, or will be;
    /// `None` when it was purged.
    #[must_use]
    pub fn segment_from(&self, index: u64) -> Option<u64> {
        let current = self.log.current_segment();
        self.read_state().segment_from(index, current)
    }

    /// The entry the log goes on from without a gap: the last one a snapshot
    /// brought that the log did not hold; 0 when there was none. Read after
    /// the log's durable end, it covers every purge before that end.
    #[must_use]
    pub fn goes_on_from(&self) -> u64 {
        // A purge gives its record to the log, then says so in the state.
        let _guard = self.lock_writes();
        self.read_state().from
    }

    /// Waits until everything given to the log so far is durable.
    ///
    /// # Errors
    /// The group log's refusals.
    pub fn settle(&self) -> Result<(), EntryLogError> {
        Ok(self.log.settle()?)
    }
}
