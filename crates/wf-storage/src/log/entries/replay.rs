//! Rebuilding an entry log's state from its records as it opens.

use std::collections::VecDeque;

use super::super::group::{GroupLog, Position, Recovered};
use super::codec::{self, Record};
use super::kept::{Disk, State};
use super::{EntryId, EntryLogError};

/// The entries the records held one after another, which the state does not
/// keep up to its last purge: whether a purge named one the log did not have.
/// One whose segment is gone was held when the entry after it was kept.
#[derive(Default)]
struct Seen {
    run: VecDeque<EntryId>,
    purged: u64,
    from: u64,
}

impl Seen {
    fn truncate(&mut self, after: Option<u64>) {
        let keep = after.map_or(0, |after| self.run.partition_point(|id| id.index <= after));
        self.run.truncate(keep);
    }

    fn entry(&mut self, id: EntryId) {
        self.truncate(id.index.checked_sub(1));
        self.run.push_back(id);
    }

    fn purge(&mut self, upto: EntryId) {
        if upto.index <= self.purged {
            return;
        }
        let gone = self.run.partition_point(|id| id.index <= upto.index);
        let held = if let Some(last) = gone.checked_sub(1) {
            self.run.get(last) == Some(&upto)
        } else {
            let next = self.run.front().map(|first| first.index);
            next.is_some() && next == upto.index.checked_add(1)
        };
        if !held {
            self.from = upto.index;
        }
        self.run.drain(..gone);
        self.purged = upto.index;
    }
}

impl State {
    /// Rebuilds the in-memory state by replaying recovered group log records
    /// from the highest purge. Each record is consumed: an entry keeps the
    /// bytes of the record it came in (behind its header), where copying them
    /// out held the whole log twice at the peak of every restart.
    pub(super) fn replay(
        recovered: Recovered,
        window: usize,
        log: &GroupLog,
    ) -> Result<Self, EntryLogError> {
        let Recovered {
            records, positions, ..
        } = recovered;
        let purged = records
            .iter()
            .filter_map(|record| codec::purge_of(record))
            .max_by_key(|upto| upto.index);
        let mut state = Self::new(window, purged);
        let mut seen = Seen::default();
        for (position, record) in records.into_iter().enumerate() {
            if let Some(id) = codec::entry_id_of(&record) {
                seen.entry(id);
                state.replay_entry(id, record, positions.get(position).copied(), position)?;
                continue;
            }
            match codec::decode(&record).ok_or(EntryLogError::Malformed { record: position })? {
                Record::Truncate(after) => {
                    seen.truncate(after);
                    state.truncate(after);
                }
                Record::Vote(vote) => state.vote = Some(vote),
                Record::Purge(upto) => {
                    seen.purge(upto);
                    state.purge(upto);
                }
                Record::Voter => state.voter = true,
                Record::Entry(..) => return Err(EntryLogError::Malformed { record: position }),
            }
        }
        state.from = seen.from;
        state.evict(log);
        Ok(state)
    }

    fn replay_entry(
        &mut self,
        id: EntryId,
        record: Vec<u8>,
        at: Option<Position>,
        position: usize,
    ) -> Result<(), EntryLogError> {
        if self.is_purged(id) {
            return Ok(());
        }
        let at = at.ok_or(EntryLogError::Malformed { record: position })?;
        let bytes = codec::take_entry_bytes(record);
        self.push(id, bytes, (at.segment, Disk::At(at)))
    }
}
