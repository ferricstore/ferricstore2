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
mod committed;
mod held_back;
mod kept;
mod notifier;
mod port;
mod read;
mod replay;
#[cfg(test)]
mod tests;

use std::fmt;
use std::path::Path;
use std::sync::{
    Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard,
};

use super::group::{
    DirectoryStorage, GroupLog, GroupLogError, GroupLogLimits, LogGauge, PREFIX_BYTES,
    SegmentStorage,
};
pub(crate) use committed::Committed;
pub use held_back::Floor;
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
    /// Serializes mutating operations so `GroupLog` enqueue order matches
    /// in-memory `State` updates without holding `state.write()` across I/O.
    write_lock: Mutex<()>,
    state: RwLock<State>,
    block: BlockCache,
    log: Arc<GroupLog>,
    /// What a backup still needs of the segments, when there is one.
    floor: Arc<OnceLock<Floor>>,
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
        Self::open_with(Arc::new(storage), limits, window)
    }

    /// Opens the entry log kept in `storage` and replays its records, keeping
    /// at most `window` bytes of entry bytes in memory.
    ///
    /// # Errors
    /// The group log's refusals, a record this log did not write, and an
    /// entry that does not follow the one before it.
    pub fn open_with(
        storage: Arc<dyn SegmentStorage>,
        limits: GroupLogLimits,
        window: usize,
    ) -> Result<Self, EntryLogError> {
        let mut purged: Option<EntryId> = None;
        let (log, found) = GroupLog::open_replaying_records(storage, limits, |record| {
            if let Some(upto) = codec::purge_of(record)
                && purged.is_none_or(|held| held.index <= upto.index)
            {
                purged = Some(upto);
            }
            Ok::<(), GroupLogError>(())
        })?;
        log.track_positions();
        let state = State::replay(&log, (&found.segments, purged), window)?;
        let log = Arc::new(log);
        Ok(Self {
            notifier: Notifier::start(Arc::clone(&log))?,
            write_lock: Mutex::new(()),
            state: RwLock::new(state),
            block: BlockCache::default(),
            log,
            floor: Arc::default(),
        })
    }

    fn lock_writes(&self) -> MutexGuard<'_, ()> {
        self.write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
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
        self.read_state().bounds()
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

    /// What tells how the log stands (ADR-051).
    #[must_use]
    pub fn gauge(&self) -> LogGauge {
        self.log.gauge()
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
        let _guard = self.lock_writes();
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
        let _guard = self.lock_writes();
        if !self.read_state().voter {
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
        if entries.is_empty() {
            done.call(Ok(()));
            return Ok(());
        }
        let guard = self.lock_writes();
        let (purged, last) = self.read_state().bounds();
        let (total_framed, target_bytes) =
            kept::validate_append(purged, last, &entries, self.log.limits())?;
        let sequence = if entries.len() == 1 || total_framed <= target_bytes {
            let records = entries
                .iter()
                .map(|(id, bytes)| (codec::entry_header(*id), bytes.clone()))
                .collect();
            self.write_chunk(entries, records)?
        } else {
            self.append_chunks(entries, target_bytes)?
        };
        drop(guard);
        self.notifier.notify(sequence, done);
        Ok(())
    }

    fn append_chunks(
        &self,
        entries: Vec<(EntryId, EntryBytes)>,
        target_bytes: usize,
    ) -> Result<u64, EntryLogError> {
        let mut chunk = Vec::new();
        let mut records = Vec::new();
        let mut chunk_bytes = 0_usize;
        let mut sequence = 0_u64;
        for (id, bytes) in entries {
            let header = codec::entry_header(id);
            let framed = PREFIX_BYTES
                .saturating_add(bytes.len())
                .saturating_add(kept::RECORD_PREFIX_BYTES);
            if !records.is_empty() && chunk_bytes.saturating_add(framed) > target_bytes {
                sequence = self.write_chunk(chunk.drain(..), std::mem::take(&mut records))?;
                chunk_bytes = 0;
            }
            chunk_bytes = chunk_bytes.saturating_add(framed);
            records.push((header, bytes.clone()));
            chunk.push((id, bytes));
        }
        if !records.is_empty() {
            sequence = self.write_chunk(chunk, records)?;
        }
        Ok(sequence)
    }

    /// Queues one batch without holding `state.write()`, then keeps its
    /// entries once the log accepted it.
    fn write_chunk(
        &self,
        entries: impl IntoIterator<Item = (EntryId, EntryBytes)>,
        records: Vec<([u8; PREFIX_BYTES], EntryBytes)>,
    ) -> Result<u64, EntryLogError> {
        let segment = self.log.current_segment();
        let sequence = self.log.append_prefixed_batch(records)?;
        let mut state = self.write_state();
        for (index, (id, bytes)) in entries.into_iter().enumerate() {
            let index = u32::try_from(index).map_err(|_| GroupLogError::TooLarge)?;
            state.push(id, bytes, (segment, Disk::Batch(sequence, index)))?;
        }
        state.evict(&self.log);
        Ok(sequence)
    }

    /// Drops every entry after index `after` (all with `None`); returns once
    /// durable.
    ///
    /// # Errors
    /// The group log's refusals.
    pub fn truncate_after(&self, after: Option<u64>) -> Result<(), EntryLogError> {
        let _guard = self.lock_writes();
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
        let guard = self.lock_writes();
        let (vote, voter) = self.read_state().vote_and_voter();
        let mut records = vec![codec::purge(upto)];
        records.extend(vote.as_deref().map(codec::vote));
        records.extend(voter.then(codec::voter));
        // The markers land in this segment or a later one.
        let markers = self.log.current_segment();
        let sequence = self.log.append_batch(records)?;
        let (keep_from, forget_before) = self.write_state().apply_purge(upto, markers, sequence);
        drop(guard);
        self.block.evict_before(keep_from);
        let log = Arc::clone(&self.log);
        let floor = Arc::clone(&self.floor);
        self.notifier.notify(
            sequence,
            Completion::Group(Box::new(move |durable| {
                // Not an entry: nothing reads it back; also drop purged
                // batches' tracked positions so `Positions` stays bounded.
                let _position = log.position(sequence);
                if durable.is_ok() {
                    log.forget_positions_before(forget_before);
                    let before = floor.get().map_or(keep_from, |floor| floor(keep_from));
                    let _removed = log.remove_before(before);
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
