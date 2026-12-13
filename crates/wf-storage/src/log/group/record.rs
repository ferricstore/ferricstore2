//! Queued batches for the group log: owned record buffers, packed flat
//! record buffers (`append_packed_batch`), or fixed-prefix + shared-body
//! records (zero-copy entry log appends).

use wf_ports::consensus::log::EntryBytes;

use super::GroupLogError;
use super::block::{self, BLOCK_HEADER_BYTES, IN_PLACE_BYTES};

/// Length of an entry log record header (`'E'`, term, node, index).
pub(in super::super) const PREFIX_BYTES: usize = 25;

/// Record length prefix in the block payload (`u32`).
const RECORD_PREFIX_BYTES: usize = 4;

/// Raw unvalidated batch variants accepted from callers.
pub(super) enum RawBatch {
    /// Owned record buffers (`GroupLog::append_batch`).
    Owned(Vec<Vec<u8>>),
    /// One flat buffer of concatenated records plus each record's byte length
    /// (`GroupLog::append_packed_batch`).
    Packed { bytes: Vec<u8>, lengths: Vec<u32> },
    /// One flat buffer of already length-framed records (`[u32_be len][rec]...`,
    /// `GroupLog::append_framed_batch`), matching block payload layout directly.
    Framed(Vec<u8>),
    /// Fixed-prefix + shared-body records (`EntryLog::append`).
    Prefixed(Vec<([u8; PREFIX_BYTES], EntryBytes)>),
}

/// Validated batch payload ready for the group log writer.
pub(super) enum BatchKind {
    Owned(Vec<Vec<u8>>),
    Packed { bytes: Vec<u8>, lengths: Vec<u32> },
    Framed(Vec<u8>),
    Prefixed(Vec<([u8; PREFIX_BYTES], EntryBytes)>),
}

/// One validated batch queued for the writer, carrying precomputed metadata
/// so the writer thread never re-scans records for sizing.
pub(super) struct Batch {
    pub(super) kind: BatchKind,
    /// Total encoded payload bytes (record bytes + 4-byte length prefix each).
    pub(super) payload_bytes: usize,
    /// Number of records in this batch.
    pub(super) records: usize,
    /// Whether any record in this batch reaches `IN_PLACE_BYTES`.
    pub(super) has_in_place: bool,
}

impl RawBatch {
    /// Validates limits in a single pass and builds a [`Batch`] with
    /// precomputed payload metadata.
    pub(super) fn validate(
        self,
        max_record_bytes: usize,
        max_block_bytes: usize,
    ) -> Result<Batch, GroupLogError> {
        let (kind, payload_bytes, records, has_in_place) = match self {
            Self::Owned(records) => {
                let (payload, in_place) = validate_lengths(
                    records.iter().map(Vec::len),
                    max_record_bytes,
                    max_block_bytes,
                )?;
                let count = records.len();
                (BatchKind::Owned(records), payload, count, in_place)
            }
            Self::Packed { bytes, lengths } => {
                let (payload, in_place) =
                    validate_packed(&bytes, &lengths, max_record_bytes, max_block_bytes)?;
                let count = lengths.len();
                (
                    BatchKind::Packed { bytes, lengths },
                    payload,
                    count,
                    in_place,
                )
            }
            Self::Framed(bytes) => {
                let (count, in_place) = validate_framed(&bytes, max_record_bytes, max_block_bytes)?;
                let payload = bytes.len();
                (BatchKind::Framed(bytes), payload, count, in_place)
            }
            Self::Prefixed(records) => {
                let (payload, in_place) =
                    validate_prefixed(&records, max_record_bytes, max_block_bytes)?;
                let count = records.len();
                (BatchKind::Prefixed(records), payload, count, in_place)
            }
        };
        Ok(Batch {
            kind,
            payload_bytes,
            records,
            has_in_place,
        })
    }
}

fn validate_lengths(
    lengths: impl ExactSizeIterator<Item = usize>,
    max_record_bytes: usize,
    max_block_bytes: usize,
) -> Result<(usize, bool), GroupLogError> {
    if lengths.len() == 0 {
        return Err(GroupLogError::EmptyBatch);
    }
    let mut payload = 0_usize;
    let mut has_in_place = false;
    for len in lengths {
        if len > max_record_bytes {
            return Err(GroupLogError::TooLarge);
        }
        has_in_place |= len >= IN_PLACE_BYTES;
        payload = len
            .checked_add(RECORD_PREFIX_BYTES)
            .and_then(|framed| payload.checked_add(framed))
            .ok_or(GroupLogError::TooLarge)?;
    }
    if payload
        .checked_add(BLOCK_HEADER_BYTES)
        .is_none_or(|block_bytes| block_bytes > max_block_bytes)
    {
        return Err(GroupLogError::TooLarge);
    }
    Ok((payload, has_in_place))
}

fn validate_packed(
    bytes: &[u8],
    lengths: &[u32],
    max_record_bytes: usize,
    max_block_bytes: usize,
) -> Result<(usize, bool), GroupLogError> {
    if lengths.is_empty() {
        return Err(GroupLogError::EmptyBatch);
    }
    let mut total_bytes = 0_usize;
    let mut has_in_place = false;
    for &len_u32 in lengths {
        let len = usize::try_from(len_u32).map_err(|_| GroupLogError::TooLarge)?;
        if len > max_record_bytes {
            return Err(GroupLogError::TooLarge);
        }
        has_in_place |= len >= IN_PLACE_BYTES;
        total_bytes = total_bytes
            .checked_add(len)
            .ok_or(GroupLogError::TooLarge)?;
    }
    if total_bytes != bytes.len() {
        return Err(GroupLogError::TooLarge);
    }
    let prefixes = lengths
        .len()
        .checked_mul(RECORD_PREFIX_BYTES)
        .ok_or(GroupLogError::TooLarge)?;
    let payload = total_bytes
        .checked_add(prefixes)
        .ok_or(GroupLogError::TooLarge)?;
    if payload
        .checked_add(BLOCK_HEADER_BYTES)
        .is_none_or(|block_bytes| block_bytes > max_block_bytes)
    {
        return Err(GroupLogError::TooLarge);
    }
    Ok((payload, has_in_place))
}

fn validate_framed(
    bytes: &[u8],
    max_record_bytes: usize,
    max_block_bytes: usize,
) -> Result<(usize, bool), GroupLogError> {
    if bytes.is_empty() {
        return Err(GroupLogError::EmptyBatch);
    }
    if bytes
        .len()
        .checked_add(BLOCK_HEADER_BYTES)
        .is_none_or(|block_bytes| block_bytes > max_block_bytes)
    {
        return Err(GroupLogError::TooLarge);
    }
    let mut cursor = bytes;
    let mut count = 0_usize;
    let mut has_in_place = false;
    while let Some((prefix, rest)) = cursor.split_first_chunk::<RECORD_PREFIX_BYTES>() {
        let len =
            usize::try_from(u32::from_be_bytes(*prefix)).map_err(|_| GroupLogError::TooLarge)?;
        if len > max_record_bytes {
            return Err(GroupLogError::TooLarge);
        }
        let (_, after) = rest.split_at_checked(len).ok_or(GroupLogError::TooLarge)?;
        has_in_place |= len >= IN_PLACE_BYTES;
        count = count.checked_add(1).ok_or(GroupLogError::TooLarge)?;
        cursor = after;
    }
    if !cursor.is_empty() || count == 0 {
        return Err(GroupLogError::TooLarge);
    }
    Ok((count, has_in_place))
}

fn validate_prefixed(
    records: &[([u8; PREFIX_BYTES], EntryBytes)],
    max_record_bytes: usize,
    max_block_bytes: usize,
) -> Result<(usize, bool), GroupLogError> {
    if records.is_empty() {
        return Err(GroupLogError::EmptyBatch);
    }
    let mut payload = 0_usize;
    let mut has_in_place = false;
    for (prefix, body) in records {
        let len = prefix
            .len()
            .checked_add(body.len())
            .ok_or(GroupLogError::TooLarge)?;
        if len > max_record_bytes {
            return Err(GroupLogError::TooLarge);
        }
        has_in_place |= len >= IN_PLACE_BYTES;
        payload = len
            .checked_add(RECORD_PREFIX_BYTES)
            .and_then(|framed| payload.checked_add(framed))
            .ok_or(GroupLogError::TooLarge)?;
    }
    if payload
        .checked_add(BLOCK_HEADER_BYTES)
        .is_none_or(|block_bytes| block_bytes > max_block_bytes)
    {
        return Err(GroupLogError::TooLarge);
    }
    Ok((payload, has_in_place))
}

impl Batch {
    /// Record bytes plus each record's 4-byte length prefix.
    pub(super) const fn queued_bytes(&self) -> usize {
        self.payload_bytes
    }

    /// Bytes of this batch that are copied into `Builder.buffer` (excluding
    /// records written in place via vectored I/O).
    pub(super) fn copied_bytes(&self) -> usize {
        if !self.has_in_place {
            return self.payload_bytes;
        }
        match &self.kind {
            BatchKind::Owned(records) => records
                .iter()
                .fold(0_usize, |total, record| add_copied(total, record.len(), 0)),
            BatchKind::Packed { lengths, .. } => lengths.iter().fold(0_usize, |total, &len| {
                add_copied(total, usize::try_from(len).unwrap_or(usize::MAX), 0)
            }),
            BatchKind::Framed(bytes) => framed_copied_bytes(bytes),
            BatchKind::Prefixed(records) => {
                records.iter().fold(0_usize, |total, (prefix, body)| {
                    add_copied(total, prefix.len().saturating_add(body.len()), prefix.len())
                })
            }
        }
    }

    /// Ensures `block::batch_fits` agrees on a single-record limit check.
    pub(super) fn single_fits(record_bytes: usize, max_block_bytes: usize) -> Option<bool> {
        block::batch_fits([record_bytes], max_block_bytes)
    }
}

fn framed_copied_bytes(mut cursor: &[u8]) -> usize {
    let mut total = 0_usize;
    while let Some((prefix, rest)) = cursor.split_first_chunk::<RECORD_PREFIX_BYTES>() {
        let len = usize::try_from(u32::from_be_bytes(*prefix)).unwrap_or(usize::MAX);
        let Some((_, after)) = rest.split_at_checked(len) else {
            break;
        };
        total = add_copied(total, len, 0);
        cursor = after;
    }
    total
}

const fn add_copied(total: usize, len: usize, in_place_prefix: usize) -> usize {
    let copied = if len < IN_PLACE_BYTES {
        len
    } else {
        in_place_prefix
    };
    total
        .saturating_add(copied)
        .saturating_add(RECORD_PREFIX_BYTES)
}
