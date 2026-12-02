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
#[cfg(test)]
mod tests;

use std::fmt;
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use super::group::{DirectoryStorage, GroupLog, GroupLogError, GroupLogLimits, SegmentStorage};
use codec::Record;
use kept::{Disk, State};
pub use notifier::Durable;
use notifier::Notifier;
pub use wf_ports::consensus::log::EntryId;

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
    state: Mutex<State>,
    log: Arc<GroupLog>,
}

fn segment_of(segments: &[u64], starts: &[usize], position: usize) -> u64 {
    segments
        .iter()
        .zip(starts)
        .take_while(|(_, start)| **start <= position)
        .last()
        .map_or(0, |(segment, _)| *segment)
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
        // Replay starts from the highest purge. A purge removes the segments
        // before its oldest kept entry, which can leave an older purge's
        // mark ahead of entries whose predecessors went with them; its own
        // mark comes after those entries.
        let purged = recovered
            .records
            .iter()
            .filter_map(|record| match codec::decode(record) {
                Some(Record::Purge(upto)) => Some(upto),
                _ => None,
            })
            .max_by_key(|upto| upto.index);
        let mut state = State::new(window, purged);
        for (position, record) in recovered.records.iter().enumerate() {
            match codec::decode(record).ok_or(EntryLogError::Malformed { record: position })? {
                // Purged; it was kept in a segment with later entries.
                Record::Entry(id, _)
                    if state.purged.is_some_and(|purged| id.index <= purged.index) => {}
                Record::Entry(id, bytes) => {
                    let segment = segment_of(&recovered.segments, &recovered.starts, position);
                    let at = recovered
                        .positions
                        .get(position)
                        .copied()
                        .ok_or(EntryLogError::Malformed { record: position })?;
                    state.push(id, bytes.into(), (segment, Disk::At(at)))?;
                }
                Record::Truncate(after) => state.truncate(after),
                Record::Vote(vote) => state.vote = Some(vote),
                Record::Purge(upto) => state.purge(upto),
                Record::Voter => state.voter = true,
            }
        }
        state.evict(&log);
        let log = Arc::new(log);
        Ok(Self {
            notifier: Notifier::start(Arc::clone(&log))?,
            state: Mutex::new(state),
            log,
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The last purged id and the last entry's id (the purged one when no
    /// entry is kept).
    #[must_use]
    pub fn bounds(&self) -> (Option<EntryId>, Option<EntryId>) {
        let state = self.state();
        (state.purged, state.last())
    }

    /// The last saved vote.
    #[must_use]
    pub fn vote(&self) -> Option<Vec<u8>> {
        self.state().vote.clone()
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
        self.state().memory
    }

    /// Saves `vote`; returns once it is durable.
    ///
    /// # Errors
    /// The group log's refusals.
    pub fn save_vote(&self, vote: &[u8]) -> Result<(), EntryLogError> {
        self.write_durably(vec![codec::vote(vote)])?;
        self.state().vote = Some(vote.to_vec());
        Ok(())
    }

    /// Whether the log's member may vote (ADR-019).
    #[must_use]
    pub fn voter(&self) -> bool {
        self.state().voter
    }

    /// Marks that the log's member may vote; returns once it is durable.
    ///
    /// # Errors
    /// The group log's refusals.
    pub fn save_voter(&self) -> Result<(), EntryLogError> {
        if !self.voter() {
            self.write_durably(vec![codec::voter()])?;
            self.state().voter = true;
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
        entries: Vec<(EntryId, Vec<u8>)>,
        done: Durable,
    ) -> Result<(), EntryLogError> {
        let mut state = self.state();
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
        let mut chunk: Vec<(EntryId, Arc<[u8]>)> = Vec::new();
        let mut records: Vec<Vec<u8>> = Vec::new();
        let mut chunk_bytes = 0_usize;
        let mut sequence = None;
        for (id, bytes) in entries {
            let record = codec::entry(id, &bytes);
            let size = record.len().saturating_add(4);
            if !records.is_empty() && chunk_bytes.saturating_add(size) > max_bytes {
                sequence = Some(self.write_chunk(&mut state, &mut chunk, &mut records)?);
                chunk_bytes = 0;
            }
            chunk_bytes = chunk_bytes.saturating_add(size);
            chunk.push((id, bytes.into()));
            records.push(record);
        }
        if !records.is_empty() {
            sequence = Some(self.write_chunk(&mut state, &mut chunk, &mut records)?);
        }
        drop(state);
        match sequence {
            Some(sequence) => self.notifier.notify(sequence, done),
            None => done(Ok(())),
        }
        Ok(())
    }

    /// Queues one batch and keeps its entries once the log accepted it.
    fn write_chunk(
        &self,
        state: &mut State,
        chunk: &mut Vec<(EntryId, Arc<[u8]>)>,
        records: &mut Vec<Vec<u8>>,
    ) -> Result<u64, EntryLogError> {
        let segment = self.log.current_segment();
        let sequence = self.log.append_batch(std::mem::take(records))?;
        for (index, (id, bytes)) in chunk.drain(..).enumerate() {
            let index = u32::try_from(index).map_err(|_| GroupLogError::TooLarge)?;
            state.push(id, bytes, (segment, Disk::Batch(sequence, index)))?;
        }
        state.evict(&self.log);
        Ok(sequence)
    }

    /// The kept entries with indexes in `range`, in order.
    #[must_use]
    pub fn entries(&self, range: Range<u64>) -> Vec<(EntryId, Arc<[u8]>)> {
        let mut state = self.state();
        let Some(first) = state.entries.front().map(|kept| kept.id.index) else {
            return Vec::new();
        };
        let skip = usize::try_from(range.start.saturating_sub(first)).unwrap_or(usize::MAX);
        let count = range.end.saturating_sub(range.start.max(first));
        let end = skip
            .saturating_add(usize::try_from(count).unwrap_or(usize::MAX))
            .min(state.entries.len());
        let mut read = Vec::new();
        for at in skip..end {
            // An entry that cannot be read ends the run here.
            let (Some(id), Some(bytes)) = (
                state.entries.get(at).map(|kept| kept.id),
                state.bytes(at, &self.log),
            ) else {
                break;
            };
            read.push((id, bytes));
        }
        read
    }

    /// Drops every entry after index `after` (all with `None`); returns once
    /// durable.
    ///
    /// # Errors
    /// The group log's refusals.
    pub fn truncate_after(&self, after: Option<u64>) -> Result<(), EntryLogError> {
        self.write_durably(vec![codec::truncate(after)])?;
        self.state().truncate(after);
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
        let vote = self.vote();
        let mut records = vec![codec::purge(upto)];
        records.extend(vote.as_deref().map(codec::vote));
        records.extend(self.voter().then(codec::voter));
        // The markers land in this segment or a later one.
        let markers = self.log.current_segment();
        let sequence = self.log.append_batch(records)?;
        let keep_from = {
            let mut state = self.state();
            state.purge(upto);
            state
                .entries
                .front()
                .map_or(markers, |kept| kept.segment.min(markers))
        };
        let log = Arc::clone(&self.log);
        self.notifier.notify(
            sequence,
            Box::new(move |durable| {
                // Not an entry: nothing reads it back.
                let _position = log.position(sequence);
                // A removal that fails leaves valid segments, which the
                // next purge removes; a closed log removes none.
                if durable.is_ok() {
                    let _removed = log.remove_before(keep_from);
                }
            }),
        );
        Ok(())
    }

    /// Closes the log as its member stops: every change from now on, and
    /// every one still waiting on its sync, is refused, appends' completions
    /// included, and nothing more reaches the segments; reading goes on
    /// ([`GroupLog::close`]).
    pub fn close(&self) {
        self.log.close();
    }
}
