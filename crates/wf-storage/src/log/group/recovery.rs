//! Opening the group log: every segment is read in order. Segment numbers
//! must be contiguous; removed checkpoints leave only a missing prefix. Only
//! the last segment may end in a torn tail, which is cut: the last write's
//! blocks reach the disk in any order, so a block of that write after a bad
//! one is part of the tail (ADR-027). Damage anywhere else refuses to open.
//! The cut also removes the space set aside after the appends, so the
//! writer continues from the last whole block.

use super::storage::{SegmentStorage, SegmentWriter};
use super::{GroupLogError, Position};

mod segment;

use segment::Segment;

/// The writer's starting point, and what was read.
pub(super) struct Opened {
    pub(super) records: usize,
    pub(super) truncated_bytes: u64,
    pub(super) segments: Vec<u64>,
    pub(super) current: Box<dyn SegmentWriter>,
    pub(super) current_length: u64,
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

/// Reads every segment, oldest first, a piece at a time (ADR-054), handing
/// `each` every record with its place, then cuts the last one's torn tail.
pub(super) fn recover<E: From<GroupLogError>>(
    storage: &dyn SegmentStorage,
    max_block_bytes: usize,
    each: &mut impl FnMut(Position, &[u8]) -> Result<(), E>,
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
    let mut records = again(storage, earlier, max_block_bytes, each)?;
    let segment = Segment::open(storage, last, max_block_bytes)?;
    let whole = segment.length();
    let good = segment.replay(each)?;
    records = records.saturating_add(good.records);
    let truncated_bytes = whole.saturating_sub(good.bytes);
    let current = finish_last(storage, last, good.bytes, truncated_bytes)?;
    Ok(Opened {
        records,
        truncated_bytes,
        segments,
        current,
        current_length: good.bytes,
    })
}

/// Reads `segments`, whole ones, a piece at a time, handing `each` every
/// record with its place; how many there were.
pub(super) fn again<E: From<GroupLogError>>(
    storage: &dyn SegmentStorage,
    segments: &[u64],
    max_block_bytes: usize,
    each: &mut impl FnMut(Position, &[u8]) -> Result<(), E>,
) -> Result<usize, E> {
    let mut records = 0_usize;
    for &number in segments {
        let segment = Segment::open(storage, number, max_block_bytes)?;
        let whole = segment.length();
        let good = segment.replay(each)?;
        if good.bytes != whole {
            return Err(GroupLogError::Corrupt {
                segment: number,
                offset: good.bytes,
            }
            .into());
        }
        records = records.saturating_add(good.records);
    }
    Ok(records)
}
