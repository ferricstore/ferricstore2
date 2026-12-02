//! Opening the group log: every segment is read in order. Segment numbers
//! must be contiguous; removed checkpoints leave only a missing prefix. Only
//! the last segment may end in a torn tail, which is cut: the last write's
//! blocks reach the disk in any order, so a block of that write after a bad
//! one is part of the tail (ADR-027). Damage anywhere else refuses to open.
//! The cut also removes the space set aside after the appends, so the
//! writer continues from the last whole block.

use super::storage::{SegmentStorage, SegmentWriter};
use super::{GroupLogError, Position, block};

/// The recovered log and the writer's starting point.
pub(super) struct Opened {
    pub(super) records: Vec<Vec<u8>>,
    /// Where each record is.
    pub(super) positions: Vec<Position>,
    pub(super) truncated_bytes: u64,
    pub(super) segments: Vec<u64>,
    /// Where each segment's records start in `records`.
    pub(super) starts: Vec<usize>,
    pub(super) current: Box<dyn SegmentWriter>,
    pub(super) current_length: u64,
}

fn length(bytes: usize) -> Result<u64, GroupLogError> {
    u64::try_from(bytes).map_err(|_| GroupLogError::Unavailable)
}

pub(super) fn recover(
    storage: &dyn SegmentStorage,
    max_block_bytes: usize,
) -> Result<Opened, GroupLogError> {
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
    let Some((&last, earlier)) = segments.split_last() else {
        let current = storage.create(0).map_err(|_| GroupLogError::Uncertain)?;
        return Ok(Opened {
            records: Vec::new(),
            positions: Vec::new(),
            truncated_bytes: 0,
            segments: vec![0],
            starts: vec![0],
            current,
            current_length: 0,
        });
    };
    let mut records = Vec::new();
    let mut positions = Vec::new();
    let mut starts = Vec::with_capacity(segments.len());
    for &segment in earlier {
        starts.push(records.len());
        let bytes = storage
            .read(segment)
            .map_err(|_| GroupLogError::Unavailable)?;
        let (segment_records, placed, good) = scan(&bytes, segment, max_block_bytes)?;
        if good != bytes.len() {
            let offset = length(good)?;
            return Err(GroupLogError::Corrupt { segment, offset });
        }
        records.extend(segment_records);
        positions.extend(at(segment, &placed)?);
    }
    let bytes = storage.read(last).map_err(|_| GroupLogError::Unavailable)?;
    let (last_records, placed, good) = scan(&bytes, last, max_block_bytes)?;
    starts.push(records.len());
    records.extend(last_records);
    positions.extend(at(last, &placed)?);
    let current_length = length(good)?;
    let cut = bytes
        .len()
        .checked_sub(good)
        .ok_or(GroupLogError::Unavailable)?;
    let truncated_bytes = length(cut)?;
    if truncated_bytes > 0 {
        storage
            .truncate(last, current_length)
            .map_err(|_| GroupLogError::Uncertain)?;
    }
    let current = storage
        .reopen(last)
        .map_err(|_| GroupLogError::Unavailable)?;
    Ok(Opened {
        records,
        positions,
        truncated_bytes,
        segments,
        starts,
        current,
        current_length,
    })
}

/// The positions of records `placed` in `segment`.
fn at(segment: u64, placed: &[block::Placed]) -> Result<Vec<Position>, GroupLogError> {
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
