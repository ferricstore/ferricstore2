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
    /// Where each segment's records start in `records`, by position in
    /// `segments`.
    pub starts: Vec<usize>,
}

/// What recovery found when the log was opened a segment at a time.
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
        let mut starts = Vec::new();
        let (log, replayed) = Self::recovering(storage, limits, |found| {
            starts.push(records.len());
            records.extend(found.records);
            positions.extend(recovery::positions(found.segment, &found.placed)?);
            Ok::<(), GroupLogError>(())
        })?;
        let recovered = Recovered {
            records,
            positions,
            truncated_bytes: replayed.truncated_bytes,
            segments: replayed.segments,
            starts,
        };
        Ok((log, recovered))
    }

    /// Opens the log kept in `storage` as [`Self::open_with`] does, handing
    /// each segment's records to `replay` as it is read, oldest first, so
    /// no more than one segment is in memory (ADR-049).
    ///
    /// # Errors
    /// As [`Self::open_with`], and the first error of `replay`.
    pub fn open_replaying<E: From<GroupLogError>>(
        storage: Arc<dyn SegmentStorage>,
        limits: GroupLogLimits,
        mut replay: impl FnMut(Vec<Vec<u8>>) -> Result<(), E>,
    ) -> Result<(Self, Replayed), E> {
        Self::recovering(storage, limits, |found| replay(found.records))
    }

    /// Opens the log kept in `storage` as [`Self::open_replaying`] does,
    /// handing each record as a borrowed slice directly from the segment
    /// buffer so no per-record heap allocations occur during recovery
    /// (ADR-049).
    ///
    /// # Errors
    /// As [`Self::open_with`], and the first error of `replay`.
    pub fn open_replaying_records<E: From<GroupLogError>>(
        storage: Arc<dyn SegmentStorage>,
        limits: GroupLogLimits,
        mut replay: impl FnMut(&[u8]) -> Result<(), E>,
    ) -> Result<(Self, Replayed), E> {
        let held = Self::start_open(storage.as_ref(), limits)?;
        let opened =
            recovery::recover_records(storage.as_ref(), limits.max_block_bytes, &mut replay)?;
        Ok(Self::finish_open(storage, limits, held, opened)?)
    }

    fn recovering<E: From<GroupLogError>>(
        storage: Arc<dyn SegmentStorage>,
        limits: GroupLogLimits,
        found: impl FnMut(recovery::Found) -> Result<(), E>,
    ) -> Result<(Self, Replayed), E> {
        let held = Self::start_open(storage.as_ref(), limits)?;
        let opened = recovery::recover(storage.as_ref(), limits.max_block_bytes, found)?;
        Ok(Self::finish_open(storage, limits, held, opened)?)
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
