//! Rebuilding an entry log's state from its records as it opens.

use std::collections::VecDeque;

use super::super::group::{GroupLog, Position};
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
    /// Rebuilds the in-memory state from the records of `segments`, the log's
    /// as `log` was opened, from the highest purge, `purged`. An entry's bytes
    /// past the window go as they come, so the log is never in memory whole
    /// (ADR-054).
    pub(super) fn replay(
        log: &GroupLog,
        (segments, purged): (&[u64], Option<EntryId>),
        window: usize,
    ) -> Result<Self, EntryLogError> {
        let mut state = Self::new(window, purged);
        let mut seen = Seen::default();
        let mut next = 0_usize;
        log.replay_again(segments, |at, bytes| {
            let record = next;
            next = next.saturating_add(1);
            if let Some(id) = codec::entry_id_of(bytes) {
                seen.entry(id);
                state.replay_entry(id, bytes, at)?;
                state.evict(log);
                return Ok(());
            }
            match codec::decode(bytes).ok_or(EntryLogError::Malformed { record })? {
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
                Record::Entry(..) => return Err(EntryLogError::Malformed { record }),
            }
            Ok(())
        })?;
        state.from = seen.from;
        Ok(state)
    }

    fn replay_entry(
        &mut self,
        id: EntryId,
        record: &[u8],
        at: Position,
    ) -> Result<(), EntryLogError> {
        if self.is_purged(id) {
            return Ok(());
        }
        let bytes = codec::take_entry_bytes(record.to_vec());
        self.push(id, bytes, (at.segment, Disk::At(at)))
    }
}
