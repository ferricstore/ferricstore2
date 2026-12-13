//! The entries an entry log keeps (ADR-018, ADR-024): one run of indexes,
//! the bytes of the newest ones in memory up to a window, the older ones
//! read back from their blocks in the group log's segments.

use std::collections::VecDeque;

use super::super::group::{GroupLog, Position, Recovered};
use super::codec::{self, Record};
use super::{EntryBytes, EntryId, EntryLog, EntryLogError};

/// Where an entry is on disk.
#[derive(Clone, Copy)]
pub(super) enum Disk {
    /// Its batch, by the group log sequence it was appended as, not seen
    /// written yet, and its index in the batch.
    Batch(u64, u32),
    /// Its record.
    At(Position),
}

/// Entries whose bytes [`EntryLog::set_window`] drops under one hold of the
/// entries' lock: a window cut over a full one takes many, and appends and
/// readers wait for the lock.
const EVICT_CHUNK: usize = 4_096;

/// Leading bytes of each entry kept inline in [`Kept`] even after eviction,
/// enough for prefix-based substitution without reading evicted blocks back.
pub(super) const HEAD_BYTES: usize = 9;

pub(super) struct Kept {
    pub(super) id: EntryId,
    /// Its bytes while it is among the newest entries.
    pub(super) bytes: Option<EntryBytes>,
    /// Original byte length, kept even after eviction for budgeted reads.
    pub(super) len: usize,
    /// Leading bytes of the entry, kept even after eviction.
    head: [u8; HEAD_BYTES],
    head_len: u8,
    /// The segment holding it, or an earlier one.
    pub(super) segment: u64,
    pub(super) disk: Disk,
}

impl Kept {
    /// Whether this entry's bytes start with `prefix` (non-empty).
    pub(super) fn matches_prefix(&self, prefix: &[u8]) -> bool {
        if prefix.is_empty() {
            return false;
        }
        if prefix.len() <= HEAD_BYTES {
            usize::from(self.head_len) >= prefix.len()
                && self.head.get(..prefix.len()) == Some(prefix)
        } else {
            self.bytes
                .as_ref()
                .is_some_and(|bytes| bytes.as_slice().starts_with(prefix))
        }
    }
}

#[derive(Default)]
pub(super) struct State {
    /// One run of indexes, oldest first.
    pub(super) entries: VecDeque<Kept>,
    pub(super) purged: Option<EntryId>,
    pub(super) vote: Option<Vec<u8>>,
    pub(super) voter: bool,
    /// Bytes of entry bytes kept in memory at most.
    pub(super) window: usize,
    /// Bytes of entry bytes in memory.
    pub(super) memory: usize,
    /// The position in `entries` of the oldest entry still in memory; every
    /// one before it is read from disk.
    resident: usize,
}

impl State {
    /// An empty state keeping at most `window` bytes of entry bytes in
    /// memory, after the highest purge `purged`.
    pub(super) fn new(window: usize, purged: Option<EntryId>) -> Self {
        Self {
            purged,
            window,
            ..Self::default()
        }
    }

    /// Rebuilds the in-memory state by replaying recovered group log records
    /// from the highest purge.
    pub(super) fn replay(
        recovered: &Recovered,
        window: usize,
        log: &GroupLog,
    ) -> Result<Self, EntryLogError> {
        let purged = recovered
            .records
            .iter()
            .filter_map(|record| match codec::decode(record) {
                Some(Record::Purge(upto)) => Some(upto),
                _ => None,
            })
            .max_by_key(|upto| upto.index);
        let mut state = Self::new(window, purged);
        for (position, record) in recovered.records.iter().enumerate() {
            match codec::decode(record).ok_or(EntryLogError::Malformed { record: position })? {
                Record::Entry(id, _)
                    if state.purged.is_some_and(|purged| id.index <= purged.index) => {}
                Record::Entry(id, bytes) => {
                    let segment = recovered
                        .segments
                        .iter()
                        .zip(&recovered.starts)
                        .take_while(|(_, start)| **start <= position)
                        .last()
                        .map_or(0, |(segment, _)| *segment);
                    let at = recovered
                        .positions
                        .get(position)
                        .copied()
                        .ok_or(EntryLogError::Malformed { record: position })?;
                    state.push(id, EntryBytes::from_vec(bytes), (segment, Disk::At(at)))?;
                }
                Record::Truncate(after) => state.truncate(after),
                Record::Vote(vote) => state.vote = Some(vote),
                Record::Purge(upto) => state.purge(upto),
                Record::Voter => state.voter = true,
            }
        }
        state.evict(log);
        Ok(state)
    }
}

fn size(kept: &Kept) -> usize {
    kept.bytes.as_ref().map_or(0, EntryBytes::len)
}

impl State {
    pub(super) fn last(&self) -> Option<EntryId> {
        self.entries.back().map(|kept| kept.id).or(self.purged)
    }

    /// Whether the log keeps entry `id` now: a purge, or a truncation and
    /// a new entry at its index, took it otherwise.
    pub(super) fn holds(&self, id: EntryId) -> bool {
        let Some(first) = self.entries.front() else {
            return false;
        };
        id.index
            .checked_sub(first.id.index)
            .and_then(|at| usize::try_from(at).ok())
            .and_then(|at| self.entries.get(at))
            .is_some_and(|kept| kept.id == id)
    }

    /// Drops the entries after index `after` (all with `None`); the
    /// entries are one run of indexes, so the cut is found by arithmetic,
    /// not by looking at every one.
    pub(super) fn truncate(&mut self, after: Option<u64>) {
        let Some(first) = self.entries.front().map(|kept| kept.id.index) else {
            return;
        };
        let keep = match after {
            Some(after) if after >= first => after.saturating_sub(first).saturating_add(1),
            _ => 0,
        };
        let keep = usize::try_from(keep).unwrap_or(usize::MAX);
        let dropped: usize = self.entries.iter().skip(keep).map(size).sum();
        self.memory = self.memory.saturating_sub(dropped);
        self.entries.truncate(keep);
        self.resident = self.resident.min(self.entries.len());
        self.shrink_entries();
    }

    /// Adds an entry after the last, replacing any from its index on.
    pub(super) fn push(
        &mut self,
        id: EntryId,
        bytes: EntryBytes,
        (segment, disk): (u64, Disk),
    ) -> Result<(), EntryLogError> {
        self.truncate(id.index.checked_sub(1));
        let expected = self
            .last()
            .map_or(Some(id.index), |last| last.index.checked_add(1));
        if expected != Some(id.index) {
            return Err(EntryLogError::Gap { index: id.index });
        }
        let len = bytes.len();
        let mut head = [0_u8; HEAD_BYTES];
        let copy_len = len.min(HEAD_BYTES);
        if let (Some(dst), Some(src)) = (head.get_mut(..copy_len), bytes.as_slice().get(..copy_len))
        {
            dst.copy_from_slice(src);
        }
        let head_len = u8::try_from(copy_len).unwrap_or(0);
        self.memory = self.memory.saturating_add(len);
        self.entries.push_back(Kept {
            id,
            bytes: Some(bytes),
            len,
            head,
            head_len,
            segment,
            disk,
        });
        Ok(())
    }

    pub(super) fn purge(&mut self, upto: EntryId) {
        while self
            .entries
            .front()
            .is_some_and(|kept| kept.id.index <= upto.index)
        {
            if let Some(kept) = self.entries.pop_front() {
                self.memory = self.memory.saturating_sub(size(&kept));
            }
            self.resident = self.resident.saturating_sub(1);
        }
        if self.purged.is_none_or(|purged| purged.index < upto.index) {
            self.purged = Some(upto);
        }
        self.shrink_entries();
    }

    fn shrink_entries(&mut self) {
        let cap = self.entries.capacity();
        if cap > 4_096 && self.entries.len().saturating_mul(4) < cap {
            self.entries.shrink_to(self.entries.len().max(1_024));
        }
    }

    /// The oldest group log batch sequence still referenced by any kept entry.
    pub(super) fn oldest_batch_sequence(&self) -> Option<u64> {
        self.entries.iter().find_map(|kept| match kept.disk {
            Disk::Batch(sequence, _) => Some(sequence),
            Disk::At(_) => None,
        })
    }

    /// Drops the bytes of the oldest entries in memory, down to the
    /// window, for those whose batch `log` wrote; the rest wait.
    pub(super) fn evict(&mut self, log: &GroupLog) {
        let _done = self.evict_some(log, usize::MAX);
    }

    /// As [`Self::evict`], dropping the bytes of at most `max_entries`
    /// entries; whether the window is met or the next entry's batch is not
    /// written yet, so there is nothing more to drop for now.
    pub(super) fn evict_some(&mut self, log: &GroupLog, max_entries: usize) -> bool {
        let mut left = max_entries;
        while self.memory > self.window {
            if left == 0 {
                return false;
            }
            let Some(at) = self.position_of(self.resident, log) else {
                return true;
            };
            let Some(kept) = self.entries.get_mut(self.resident) else {
                return true;
            };
            kept.disk = Disk::At(at);
            let bytes = kept.bytes.take().map_or(0, |bytes| bytes.len());
            self.memory = self.memory.saturating_sub(bytes);
            self.resident = self.resident.saturating_add(1);
            left = left.saturating_sub(1);
        }
        true
    }

    /// Where entry `at` is on disk, once its batch was written: a batch's
    /// position is given once, so it is set on every entry of the batch.
    fn position_of(&mut self, at: usize, log: &GroupLog) -> Option<Position> {
        let (sequence, _) = match self.entries.get(at)?.disk {
            Disk::At(position) => return Some(position),
            Disk::Batch(sequence, index) => (sequence, index),
        };
        let first = log.position(sequence)?;
        // Every entry before this one is on disk already, and no batch
        // before this one is asked for again (a truncated one, the vote's).
        log.forget_positions_before(sequence);
        for kept in self.entries.iter_mut().skip(at) {
            let Disk::Batch(batch, index) = kept.disk else {
                break;
            };
            if batch != sequence {
                break;
            }
            kept.disk = Disk::At(Position {
                index: first.index.saturating_add(index),
                ..first
            });
        }
        match self.entries.get(at)?.disk {
            Disk::At(position) => Some(position),
            Disk::Batch(..) => None,
        }
    }
}

impl EntryLog {
    /// Keeps at most `window` bytes of entry bytes in memory from now on.
    /// A smaller window drops the oldest bytes at once, a fixed chunk of
    /// entries at a time (so one hold of the log's lock stays short); a larger one keeps the entries appended after it
    /// (bytes dropped are read back from their blocks when asked for, as
    /// before). What reads return does not change.
    pub fn set_window(&self, window: usize) {
        self.write_state().window = window;
        while !self.write_state().evict_some(&self.log, EVICT_CHUNK) {}
    }
}
