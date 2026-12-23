//! Opening the group log: every segment is read in order. Segment numbers
//! must be contiguous; removed checkpoints leave only a missing prefix. Only
//! the last segment may end in a torn tail, which is cut: the last write's
//! blocks reach the disk in any order, so a block of that write after a bad
//! one is part of the tail (ADR-027). Damage anywhere else refuses to open.
//! The cut also removes the space set aside after the appends, so the
//! writer continues from the last whole block.

use super::storage::{SegmentStorage, SegmentWriter};
use super::{GroupLogError, Position, block};

/// One segment as it was read.
pub(super) struct Found {
    pub(super) segment: u64,
    pub(super) records: Vec<Vec<u8>>,
    /// Where each record is in the segment.
    pub(super) placed: Vec<block::Placed>,
}

/// The writer's starting point, and what was read.
pub(super) struct Opened {
    pub(super) records: usize,
    pub(super) truncated_bytes: u64,
    pub(super) segments: Vec<u64>,
    pub(super) current: Box<dyn SegmentWriter>,
    pub(super) current_length: u64,
}

fn length(bytes: usize) -> Result<u64, GroupLogError> {
    u64::try_from(bytes).map_err(|_| GroupLogError::Unavailable)
}

/// The segments present, oldest first, with none missing between them.
fn contiguous(storage: &dyn SegmentStorage) -> Result<Vec<u64>, GroupLogError> {
    let mut segments = storage.segments().map_err(|_| GroupLogError::Unavailable)?;
    segments.sort_unstable();
    for pair in segments.windows(2) {
        if let [earlier, later] = pair {
            let expected = earlier.checked_add(1).ok_or(GroupLogError::Unavailable)?;
            if *later != expected {
                return Err(GroupLogError::MissingSegment { segment: expected });
            }
        }
    }
    Ok(segments)
}

/// Reads `segment`; what it holds, its length on disk and the length of its
/// whole blocks.
fn read(
    storage: &dyn SegmentStorage,
    segment: u64,
    max_block_bytes: usize,
) -> Result<(Found, usize, usize), GroupLogError> {
    let bytes = storage
        .read(segment)
        .map_err(|_| GroupLogError::Unavailable)?;
    let (records, placed, good) = scan(&bytes, segment, max_block_bytes)?;
    let found = Found {
        segment,
        records,
        placed,
    };
    Ok((found, bytes.len(), good))
}

/// Cuts any torn tail on `last`, reopens it, and ensures any already-complete
/// bytes are durably synced before `Shared::new` publishes `current_length` in
/// [`super::GroupLog::durable_end`].
fn finish_last(
    storage: &dyn SegmentStorage,
    last: u64,
    current_length: u64,
    truncated_bytes: u64,
) -> Result<Box<dyn SegmentWriter>, GroupLogError> {
    if truncated_bytes > 0 {
        storage
            .truncate(last, current_length)
            .map_err(|_| GroupLogError::Uncertain)?;
    }
    let mut current = storage
        .reopen(last)
        .map_err(|_| GroupLogError::Unavailable)?;
    if current_length > 0 && truncated_bytes == 0 {
        current.sync().map_err(|_| GroupLogError::Uncertain)?;
    }
    Ok(current)
}

/// Reads every segment, handing each to `found`, oldest first, and cuts the
/// last one's torn tail before it is handed over.
pub(super) fn recover<E: From<GroupLogError>>(
    storage: &dyn SegmentStorage,
    max_block_bytes: usize,
    mut found: impl FnMut(Found) -> Result<(), E>,
) -> Result<Opened, E> {
    let segments = contiguous(storage)?;
    let Some((&last, earlier)) = segments.split_last() else {
        let current = storage.create(0).map_err(|_| GroupLogError::Uncertain)?;
        found(Found {
            segment: 0,
            records: Vec::new(),
            placed: Vec::new(),
        })?;
        return Ok(Opened {
            records: 0,
            truncated_bytes: 0,
            segments: vec![0],
            current,
            current_length: 0,
        });
    };
    let mut records = 0_usize;
    for &segment in earlier {
        let (read, whole, good) = read(storage, segment, max_block_bytes)?;
        if good != whole {
            let offset = length(good)?;
            return Err(GroupLogError::Corrupt { segment, offset }.into());
        }
        records = records.saturating_add(read.records.len());
        found(read)?;
    }
    let (read, whole, good) = read(storage, last, max_block_bytes)?;
    let current_length = length(good)?;
    let truncated_bytes = length(whole.saturating_sub(good))?;
    let current = finish_last(storage, last, current_length, truncated_bytes)?;
    records = records.saturating_add(read.records.len());
    found(read)?;
    Ok(Opened {
        records,
        truncated_bytes,
        segments,
        current,
        current_length,
    })
}

/// Reads every segment oldest first, validates it without per-record heap
/// allocations, cuts the last segment's torn tail before handing its records
/// over, and passes each record as a borrowed slice to `replay`.
pub(super) fn recover_records<E: From<GroupLogError>>(
    storage: &dyn SegmentStorage,
    max_block_bytes: usize,
    replay: &mut impl FnMut(&[u8]) -> Result<(), E>,
) -> Result<Opened, E> {
    let segments = contiguous(storage)?;
    let Some((&last, earlier)) = segments.split_last() else {
        let current = storage.create(0).map_err(|_| GroupLogError::Uncertain)?;
        return Ok(Opened {
            records: 0,
            truncated_bytes: 0,
            segments: vec![0],
            current,
            current_length: 0,
        });
    };
    let mut records = 0_usize;
    for &segment in earlier {
        let bytes = storage
            .read(segment)
            .map_err(|_| GroupLogError::Unavailable)?;
        let valid = scan_valid(&bytes, segment, max_block_bytes)?;
        if valid.bytes != bytes.len() {
            let offset = length(valid.bytes)?;
            return Err(GroupLogError::Corrupt { segment, offset }.into());
        }
        replay_prefix(&bytes, segment, valid.bytes, replay)?;
        records = records.saturating_add(valid.records);
    }
    let bytes = storage.read(last).map_err(|_| GroupLogError::Unavailable)?;
    let valid = scan_valid(&bytes, last, max_block_bytes)?;
    let current_length = length(valid.bytes)?;
    let truncated_bytes = length(bytes.len().saturating_sub(valid.bytes))?;
    let current = finish_last(storage, last, current_length, truncated_bytes)?;
    replay_prefix(&bytes, last, valid.bytes, replay)?;
    records = records.saturating_add(valid.records);
    Ok(Opened {
        records,
        truncated_bytes,
        segments,
        current,
        current_length,
    })
}

fn replay_prefix<E: From<GroupLogError>>(
    bytes: &[u8],
    segment: u64,
    good: usize,
    replay: &mut impl FnMut(&[u8]) -> Result<(), E>,
) -> Result<(), E> {
    let prefix = bytes.get(..good).ok_or(GroupLogError::Unavailable)?;
    if !block::visit_valid(prefix, replay)? {
        return Err(GroupLogError::Corrupt {
            segment,
            offset: length(good)?,
        }
        .into());
    }
    Ok(())
}

/// The positions of records `placed` in `segment`.
pub(super) fn positions(
    segment: u64,
    placed: &[block::Placed],
) -> Result<Vec<Position>, GroupLogError> {
    placed
        .iter()
        .map(|(offset, index)| {
            Ok(Position {
                segment,
                offset: length(*offset)?,
                index: *index,
            })
        })
        .collect()
}

fn scan(
    bytes: &[u8],
    segment: u64,
    max_block_bytes: usize,
) -> Result<block::Scanned, GroupLogError> {
    block::scan(bytes, max_block_bytes).map_err(|damaged| match length(damaged) {
        Ok(offset) => GroupLogError::Corrupt { segment, offset },
        Err(error) => error,
    })
}

fn scan_valid(
    bytes: &[u8],
    segment: u64,
    max_block_bytes: usize,
) -> Result<block::ValidPrefix, GroupLogError> {
    block::scan_valid(bytes, max_block_bytes).map_err(|damaged| match length(damaged) {
        Ok(offset) => GroupLogError::Corrupt { segment, offset },
        Err(error) => error,
    })
}
