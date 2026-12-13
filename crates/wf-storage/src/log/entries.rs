//! The entry log (ADR-018): a consensus log of identified entries on the
//! group log, without consensus types.
//!
//! Every change is a group log record, so the log stays append-only: an
//! entry with its id, a truncation that drops the entries after an index (a
//! follower overwriting an uncommitted suffix), a vote, a purge that drops
//! the entries up to an id, and the mark that the member votes (ADR-019).
//! Opening replays them in order from the highest purge: an older purge's
//! mark can outlive the entries after it, which a later purge removed with
//! their segments. Appends report durability through a
//! completion called by the notifier thread; truncations, votes and the
//! mark return once durable. A purge returns at once, and once it is
//! durable the notifier thread removes the segments before the oldest kept
//! entry: the purge writes the vote, the mark and the purge again so they
//! outlive those segments. Entries since the last purge
//! are kept for readers: the newest in memory up to a window, the rest read
//! back from their blocks (ADR-024, [`kept`]).

mod codec;
mod kept;
mod notifier;
mod port;
mod read;
#[cfg(test)]
mod tests;

use std::fmt;
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use super::group::{
    DirectoryStorage, GroupLog, GroupLogError, GroupLogLimits, PREFIX_BYTES, SegmentStorage,
};
use kept::{Disk, State};
pub use notifier::Durable;
use notifier::{Completion, Notifier};
use read::BlockCache;
pub use wf_ports::consensus::log::{EntryBytes, EntryId, ReadFailed};

/// A refused open or change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryLogError {
    /// The group log refused it.
    Log(GroupLogError),
    /// A record at this position is not an entry log record.
    Malformed {
        /// Position among the recovered records.
        record: usize,
    },
    /// An entry does not follow the one before it.
    Gap {
        /// The index that did not follow.
        index: u64,
    },
}

impl fmt::Display for EntryLogError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Log(error) => write!(formatter, "entry log: {error}"),
            Self::Malformed { record } => {
                write!(formatter, "entry log record {record} is malformed")
            }
            Self::Gap { index } => write!(formatter, "entry log index {index} leaves a gap"),
        }
    }
}

impl std::error::Error for EntryLogError {}

impl From<GroupLogError> for EntryLogError {
    fn from(error: GroupLogError) -> Self {
        Self::Log(error)
    }
}

/// Bytes of entry bytes an entry log keeps in memory unless told
/// otherwise: the rest are read back from the log's segments (ADR-024).
pub const WINDOW_BYTES: usize = 64 * 1024 * 1024;

/// The open entry log.
pub struct EntryLog {
    notifier: Notifier,
    state: RwLock<State>,
    block: BlockCache,
    log: Arc<GroupLog>,
}

impl EntryLog {
    /// Opens or creates the entry log in `directory`.
    ///
    /// # Errors
    /// As [`Self::open_with`].
    pub fn open(directory: &Path, limits: GroupLogLimits) -> Result<Self, EntryLogError> {
        Self::open_keeping(directory, limits, WINDOW_BYTES)
    }

    /// Opens or creates the entry log in `directory`, keeping at most
    /// `window` bytes of entry bytes in memory.
    ///
    /// # Errors
    /// As [`Self::open_with`].
    pub fn open_keeping(
        directory: &Path,
        limits: GroupLogLimits,
        window: usize,
    ) -> Result<Self, EntryLogError> {
        let storage = DirectoryStorage::open(directory).map_err(|_| GroupLogError::Unavailable)?;
        Self::open_storage(Arc::new(storage), limits, window)
    }

    /// Opens the entry log kept in `storage` and replays its records.
    ///
    /// # Errors
    /// The group log's refusals, a record this log did not write, and an
    /// entry that does not follow the one before it.
    pub fn open_with(
        storage: Arc<dyn SegmentStorage>,
        limits: GroupLogLimits,
    ) -> Result<Self, EntryLogError> {
        Self::open_storage(storage, limits, WINDOW_BYTES)
    }

    fn open_storage(
        storage: Arc<dyn SegmentStorage>,
        limits: GroupLogLimits,
        window: usize,
    ) -> Result<Self, EntryLogError> {
        let (log, recovered) = GroupLog::open_with(storage, limits)?;
        log.track_positions();
        let state = State::replay(&recovered, window, &log)?;
        let log = Arc::new(log);
        Ok(Self {
            notifier: Notifier::start(Arc::clone(&log))?,
            state: RwLock::new(state),
            block: BlockCache::default(),
            log,
        })
    }

    fn read_state(&self) -> RwLockReadGuard<'_, State> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write_state(&self) -> RwLockWriteGuard<'_, State> {
        self.state.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// The last purged id and the last entry's id (the purged one when no
    /// entry is kept).
    #[must_use]
    pub fn bounds(&self) -> (Option<EntryId>, Option<EntryId>) {
        let state = self.read_state();
        (state.purged, state.last())
    }

    /// The last saved vote.
    #[must_use]
    pub fn vote(&self) -> Option<Vec<u8>> {
        self.read_state().vote.clone()
    }

    fn write_durably(&self, records: Vec<Vec<u8>>) -> Result<(), EntryLogError> {
        let sequence = self.log.append_batch(records)?;
        self.log.wait_durable(sequence)?;
        // Not an entry: nothing reads it back.
        let _position = self.log.position(sequence);
        Ok(())
    }

    /// Bytes of entry bytes in memory.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        self.read_state().memory
    }

    /// Saves `vote`; returns once it is durable.
    ///
    /// # Errors
    /// The group log's refusals.
    pub fn save_vote(&self, vote: &[u8]) -> Result<(), EntryLogError> {
        self.write_durably(vec![codec::vote(vote)])?;
        self.write_state().vote = Some(vote.to_vec());
        Ok(())
    }

    /// Whether the log's member may vote (ADR-019).
    #[must_use]
    pub fn voter(&self) -> bool {
        self.read_state().voter
    }

    /// Marks that the log's member may vote; returns once it is durable.
    ///
    /// # Errors
    /// The group log's refusals.
    pub fn save_voter(&self) -> Result<(), EntryLogError> {
        if !self.voter() {
            self.write_durably(vec![codec::voter()])?;
            self.write_state().voter = true;
        }
        Ok(())
    }

    /// Appends entries that follow the last one; readers see them at once
    /// and `done` is called once they are durable. Entries too large for one
    /// block together go in several batches.
    ///
    /// # Errors
    /// A gap, and the group log's refusals; `done` is then not called.
    pub fn append(
        &self,
        entries: Vec<(EntryId, EntryBytes)>,
        done: Durable,
    ) -> Result<(), EntryLogError> {
        self.append_with(entries, Completion::Group(done))
    }

    fn append_with(
        &self,
        entries: Vec<(EntryId, EntryBytes)>,
        done: Completion,
    ) -> Result<(), EntryLogError> {
        let mut state = self.write_state();
        let mut next = state.last().and_then(|last| last.index.checked_add(1));
        for (id, _) in &entries {
            if next.is_some_and(|next| id.index > next) {
                return Err(EntryLogError::Gap { index: id.index });
            }
            next = id.index.checked_add(1);
        }
        let max_bytes = self
            .log
            .limits()
            .max_block_bytes
            .checked_div(2)
            .unwrap_or(0);
        let mut chunk: Vec<(EntryId, EntryBytes)> = Vec::with_capacity(entries.len());
        let mut records: Vec<([u8; PREFIX_BYTES], EntryBytes)> = Vec::with_capacity(entries.len());
        let mut chunk_bytes = 0_usize;
        let mut sequence = None;
        for (id, bytes) in entries {
            let header = codec::entry_header(id);
            let size = header.len().saturating_add(bytes.len()).saturating_add(4);
            if !records.is_empty() && chunk_bytes.saturating_add(size) > max_bytes {
                sequence = Some(self.write_chunk(&mut state, &mut chunk, &mut records)?);
                chunk_bytes = 0;
            }
            chunk_bytes = chunk_bytes.saturating_add(size);
            records.push((header, bytes.clone()));
            chunk.push((id, bytes));
        }
        if !records.is_empty() {
            sequence = Some(self.write_chunk(&mut state, &mut chunk, &mut records)?);
        }
        drop(state);
        match sequence {
            Some(sequence) => self.notifier.notify(sequence, done),
            None => done.call(Ok(())),
        }
        Ok(())
    }

    /// Queues one batch and keeps its entries once the log accepted it.
    fn write_chunk(
        &self,
        state: &mut State,
        chunk: &mut Vec<(EntryId, EntryBytes)>,
        records: &mut Vec<([u8; PREFIX_BYTES], EntryBytes)>,
    ) -> Result<u64, EntryLogError> {
        let segment = self.log.current_segment();
        let sequence = self.log.append_prefixed_batch(std::mem::take(records))?;
        for (index, (id, bytes)) in chunk.drain(..).enumerate() {
            let index = u32::try_from(index).map_err(|_| GroupLogError::TooLarge)?;
            state.push(id, bytes, (segment, Disk::Batch(sequence, index)))?;
        }
        state.evict(&self.log);
        Ok(sequence)
    }

    /// The kept entries with indexes in `range`, in order. A range past the
    /// last entry, or reaching back before the first one kept, answers the
    /// entries kept: that is a short answer, not a failure.
    ///
    /// # Errors
    /// [`ReadFailed`] when a kept entry in `range` cannot be read back from
    /// its block (ADR-024), with the entries before it.
    pub fn entries(&self, range: Range<u64>) -> Result<Vec<(EntryId, EntryBytes)>, ReadFailed> {
        self.read_range(range, None, None)
    }

    /// Kept entries in `range` up to `max_bytes` (taking at least one entry
    /// when `range` is non-empty, with the last entry allowed to cross
    /// `max_bytes`); an entry past that point is not read, so it cannot
    /// fail the read.
    ///
    /// # Errors
    /// [`ReadFailed`] when an entry the read takes cannot be read back,
    /// with the entries before it.
    pub fn entries_budgeted(
        &self,
        range: Range<u64>,
        max_bytes: usize,
    ) -> Result<Vec<(EntryId, EntryBytes)>, ReadFailed> {
        self.read_range(range, Some(max_bytes), None)
    }

    /// Kept entries in `range`, substituting `stub` for any entry from `node`
    /// whose bytes begin with `stub` (without cloning stored payloads or
    /// reading evicted entries back from disk).
    ///
    /// # Errors
    /// [`ReadFailed`] when an entry that is not substituted cannot be read
    /// back, with the entries before it.
    pub fn entries_substituting(
        &self,
        range: Range<u64>,
        node: u64,
        stub: &EntryBytes,
    ) -> Result<Vec<(EntryId, EntryBytes)>, ReadFailed> {
        self.read_range(range, None, Some((node, stub)))
    }

    /// Drops every entry after index `after` (all with `None`); returns once
    /// durable.
    ///
    /// # Errors
    /// The group log's refusals.
    pub fn truncate_after(&self, after: Option<u64>) -> Result<(), EntryLogError> {
        self.write_durably(vec![codec::truncate(after)])?;
        self.write_state().truncate(after);
        self.block.clear();
        Ok(())
    }

    /// Drops the entries up to `upto` at once and, once that is durable,
    /// removes the segments that hold only those, on the notifier thread:
    /// a purge never waits for the disk. `OpenRaft` purges on the member's
    /// core and asks only that a purge leaves no hole; one that waited for
    /// its sync stopped the member's heartbeats for as long as the disk
    /// took. Its record is in order with every later change at once, so a
    /// vote saved after it outlives it; until it is durable a restart finds
    /// the entries again, behind the snapshot that let them go.
    ///
    /// # Errors
    /// The group log's refusals of the purge's record.
    pub fn purge(&self, upto: EntryId) -> Result<(), EntryLogError> {
        let (vote, voter) = {
            let state = self.read_state();
            (state.vote.clone(), state.voter)
        };
        let mut records = vec![codec::purge(upto)];
        records.extend(vote.as_deref().map(codec::vote));
        records.extend(voter.then(codec::voter));
        // The markers land in this segment or a later one.
        let markers = self.log.current_segment();
        let sequence = self.log.append_batch(records)?;
        let (keep_from, forget_before) = {
            let mut state = self.write_state();
            state.purge(upto);
            let keep_from = state
                .entries
                .front()
                .map_or(markers, |kept| kept.segment.min(markers));
            let forget_before = state
                .oldest_batch_sequence()
                .unwrap_or_else(|| sequence.saturating_add(1));
            (keep_from, forget_before)
        };
        self.block.evict_before(keep_from);
        let log = Arc::clone(&self.log);
        self.notifier.notify(
            sequence,
            Completion::Group(Box::new(move |durable| {
                // Not an entry: nothing reads it back; also drop purged
                // batches' tracked positions so `Positions` stays bounded.
                let _position = log.position(sequence);
                if durable.is_ok() {
                    log.forget_positions_before(forget_before);
                    let _removed = log.remove_before(keep_from);
                }
            })),
        );
        Ok(())
    }

    /// Closes the log as its member stops: every change from now on, and
    /// every one still waiting on its sync, is refused, appends' completions
    /// included, and nothing more reaches the segments; reading goes on
    /// ([`GroupLog::close`]).
    pub fn close(&self) {
        self.block.clear();
        self.log.close();
    }
}
