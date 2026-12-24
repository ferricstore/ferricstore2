//! Opening the group log: recovering its segments and starting the writer.

use std::path::Path;
use std::sync::Arc;

use super::record::Batch;
use super::storage::{DirectoryStorage, SegmentStorage};
use super::writer::{Shared, Writer};
use super::{GroupLog, GroupLogError, GroupLogLimits, Position, block, recovery, writer};

/// What recovery found when the log was opened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Recovered {
    /// Every record of every complete block, in append order.
    pub records: Vec<Vec<u8>>,
    /// Where each record is, by position in `records`.
    pub positions: Vec<Position>,
    /// Bytes cut from the end of the last segment: a torn tail, and the
    /// space set aside after the appends when the log did not close
    /// cleanly (ADR-027).
    pub truncated_bytes: u64,
    /// The segments present, oldest first.
    pub segments: Vec<u64>,
}

/// What recovery found when the log's records were handed over.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Replayed {
    /// How many records were handed over.
    pub records: usize,
    /// As [`Recovered::truncated_bytes`].
    pub truncated_bytes: u64,
    /// The segments present, oldest first.
    pub segments: Vec<u64>,
}

impl GroupLog {
    /// Opens or creates the log in `directory`, recovers it and starts the
    /// writer.
    ///
    /// # Errors
    /// As [`Self::open_with`], and [`GroupLogError::Unavailable`] when the
    /// directory cannot be created.
    pub fn open(
        directory: &Path,
        limits: GroupLogLimits,
    ) -> Result<(Self, Recovered), GroupLogError> {
        let storage = DirectoryStorage::open(directory).map_err(|_| GroupLogError::Unavailable)?;
        Self::open_with(Arc::new(storage), limits)
    }

    /// Opens the log kept in `storage`, recovers it and starts the writer.
    ///
    /// # Errors
    /// Refuses unusable limits, unreadable storage, damaged or missing
    /// segments, and a failed truncation or segment creation.
    pub fn open_with(
        storage: Arc<dyn SegmentStorage>,
        limits: GroupLogLimits,
    ) -> Result<(Self, Recovered), GroupLogError> {
        let mut records = Vec::new();
        let mut positions = Vec::new();
        let (log, replayed) = Self::open_placing(storage, limits, |position, record| {
            records.push(record.to_vec());
            positions.push(position);
            Ok::<(), GroupLogError>(())
        })?;
        let recovered = Recovered {
            records,
            positions,
            truncated_bytes: replayed.truncated_bytes,
            segments: replayed.segments,
        };
        Ok((log, recovered))
    }

    /// Opens the log kept in `storage` as [`Self::open_with`] does, handing
    /// each record to `replay` as it is read, oldest first: a segment is read
    /// a piece at a time (ADR-054), and no record is copied. A refusal may
    /// come after records were handed over: what was made of them is not the
    /// log's.
    ///
    /// # Errors
    /// As [`Self::open_with`], and the first error of `replay`.
    pub fn open_replaying_records<E: From<GroupLogError>>(
        storage: Arc<dyn SegmentStorage>,
        limits: GroupLogLimits,
        mut replay: impl FnMut(&[u8]) -> Result<(), E>,
    ) -> Result<(Self, Replayed), E> {
        Self::open_placing(storage, limits, |_, record| replay(record))
    }

    /// Opens the log as [`Self::open_replaying_records`] does, handing
    /// `replay` where each record is, too.
    ///
    /// # Errors
    /// As [`Self::open_replaying_records`].
    pub fn open_placing<E: From<GroupLogError>>(
        storage: Arc<dyn SegmentStorage>,
        limits: GroupLogLimits,
        mut replay: impl FnMut(Position, &[u8]) -> Result<(), E>,
    ) -> Result<(Self, Replayed), E> {
        let held = Self::start_open(storage.as_ref(), limits)?;
        let opened = recovery::recover(storage.as_ref(), limits.max_block_bytes, &mut replay)?;
        Ok(Self::finish_open(storage, limits, held, opened)?)
    }

    /// Hands `replay` every record of `segments` with its place once more: of
    /// a log just opened, before anything is appended to it.
    ///
    /// # Errors
    /// As [`Self::open_with`], and the first error of `replay`.
    pub(crate) fn replay_again<E: From<GroupLogError>>(
        &self,
        segments: &[u64],
        mut replay: impl FnMut(Position, &[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        let most = self.limits.max_block_bytes;
        recovery::again(self.storage.as_ref(), segments, most, &mut replay).map(drop)
    }

    fn start_open(
        storage: &dyn SegmentStorage,
        limits: GroupLogLimits,
    ) -> Result<Box<dyn Send>, GroupLogError> {
        let usable = limits.max_record_bytes > 0
            && limits.max_segment_bytes > 0
            && Batch::single_fits(limits.max_record_bytes, limits.max_block_bytes) == Some(true);
        if !usable {
            return Err(GroupLogError::TooLarge);
        }
        // Held by the writer thread, so a closed log's writer finishes its
        // write in hand before this log reads or writes the segments.
        storage.exclusive().map_err(|_| GroupLogError::Unavailable)
    }

    fn finish_open(
        storage: Arc<dyn SegmentStorage>,
        limits: GroupLogLimits,
        held: Box<dyn Send>,
        opened: recovery::Opened,
    ) -> Result<(Self, Replayed), GroupLogError> {
        let (Some(&oldest), Some(&segment)) = (opened.segments.first(), opened.segments.last())
        else {
            return Err(GroupLogError::Unavailable);
        };
        let writer = Writer {
            storage: Arc::clone(&storage),
            current: opened.current,
            segment,
            length: opened.current_length,
            oldest,
            max_block_bytes: limits.max_block_bytes,
            max_segment_bytes: limits.max_segment_bytes,
            _held: held,
            inbox: Vec::new(),
            pending: Vec::new(),
            sequences: Vec::new(),
            scratch: block::Scratch::default(),
        };
        let end = (segment, opened.current_length);
        let shared = Arc::new(Shared::new(end, limits.max_queued_bytes));
        let handle = writer::spawn(Arc::clone(&shared), writer)?;
        let log = Self {
            shared,
            storage,
            limits,
            writer: Some(handle),
        };
        let replayed = Replayed {
            records: opened.records,
            truncated_bytes: opened.truncated_bytes,
            segments: opened.segments,
        };
        Ok((log, replayed))
    }
}
