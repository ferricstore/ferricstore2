//! Block decoding and recovery scanning for the group log.

use super::{
    CHECKSUM_BYTES, FIELDS_BYTES, HEADER_BYTES, MAGIC, Placed, RECORD_PREFIX_BYTES, VERSION,
};

fn crc(fields: &[u8], payload: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(fields);
    hasher.update(payload);
    hasher.finalize()
}

/// The records of the whole valid block `bytes`; `None` when it is not one.
pub(in super::super) fn read(bytes: &[u8], max_block_bytes: usize) -> Option<Vec<Vec<u8>>> {
    let valid = validate_block(bytes, max_block_bytes).ok()?;
    if valid.size != bytes.len() {
        return None;
    }
    collect_records(valid.payload, valid.count)
}

/// Whether `bytes` consists solely of whole valid blocks up to its end,
/// validated purely by slicing with zero heap allocations.
pub(in super::super) fn verify_whole(bytes: &[u8], max_block_bytes: usize) -> bool {
    let mut rest = bytes;
    while !rest.is_empty() {
        let Ok(valid) = validate_block(rest, max_block_bytes) else {
            return false;
        };
        let Some((_, after)) = rest.split_at_checked(valid.size) else {
            return false;
        };
        rest = after;
    }
    true
}

/// Every complete block's records, where each one is (its block's offset
/// and its index in the block), and the length of the valid prefix.
pub(in super::super) type Scanned = (Vec<Vec<u8>>, Vec<Placed>, usize);

/// The byte length and record count of the valid prefix of a segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super) struct ValidPrefix {
    pub(in super::super) bytes: usize,
    pub(in super::super) records: usize,
}

/// Validates every complete block from `bytes` without allocating, returning
/// the byte length and record count of the valid prefix; the bytes after it
/// are a torn tail and space set aside after it.
///
/// # Errors
/// The offset of a damaged block that precedes a block of a later write,
/// or of a whole block in another format version.
pub(in super::super) fn scan_valid(
    bytes: &[u8],
    max_block_bytes: usize,
) -> Result<ValidPrefix, usize> {
    let mut records = 0_usize;
    let mut offset = 0_usize;
    while let Some(rest) = bytes.get(offset..).filter(|rest| !rest.is_empty()) {
        match validate_block(rest, max_block_bytes) {
            Ok(valid) => {
                records = records.saturating_add(valid.count);
                offset = offset.checked_add(valid.size).ok_or(offset)?;
            }
            Err(foreign) if foreign || later_write(rest, offset, max_block_bytes) => {
                return Err(offset);
            }
            Err(_) => {
                return Ok(ValidPrefix {
                    bytes: offset,
                    records,
                });
            }
        }
    }
    Ok(ValidPrefix {
        bytes: offset,
        records,
    })
}

/// Visits every borrowed record slice in an already-validated segment prefix
/// `bytes`, without allocating or recomputing checksums.
///
/// Returns `Ok(true)` when `bytes` framed cleanly to its end.
pub(in super::super) fn visit_valid<E>(
    mut bytes: &[u8],
    visit: &mut impl FnMut(&[u8]) -> Result<(), E>,
) -> Result<bool, E> {
    while !bytes.is_empty() {
        let Some((header, rest)) = bytes.split_at_checked(HEADER_BYTES) else {
            return Ok(false);
        };
        let Some((payload_len, count)) = header_counts(header) else {
            return Ok(false);
        };
        let Some((payload, after)) = rest.split_at_checked(payload_len) else {
            return Ok(false);
        };
        if !visit_payload(payload, count, visit)? {
            return Ok(false);
        }
        bytes = after;
    }
    Ok(true)
}

/// Recovers every complete block from `bytes`, one segment; the bytes
/// after the valid prefix are a torn tail: the rest of the last write,
/// whose blocks reach the disk in any order, and space set aside after it.
///
/// # Errors
/// The offset of a damaged block that precedes a block of a later write,
/// or of a whole block in another format version.
pub(in super::super) fn scan(bytes: &[u8], max_block_bytes: usize) -> Result<Scanned, usize> {
    let mut records = Vec::new();
    let mut placed = Vec::new();
    let mut offset = 0_usize;
    while let Some(rest) = bytes.get(offset..).filter(|rest| !rest.is_empty()) {
        let valid = match validate_block(rest, max_block_bytes) {
            Ok(valid) => valid,
            Err(foreign) if foreign || later_write(rest, offset, max_block_bytes) => {
                return Err(offset);
            }
            Err(_) => return Ok((records, placed, offset)),
        };
        for index in 0..valid.count {
            placed.push((offset, u32::try_from(index).map_err(|_| offset)?));
        }
        let Some(block_records) = collect_records(valid.payload, valid.count) else {
            return Err(offset);
        };
        records.extend(block_records);
        offset = offset.checked_add(valid.size).ok_or(offset)?;
    }
    Ok((records, placed, offset))
}

fn later_write(rest: &[u8], at: usize, max_block_bytes: usize) -> bool {
    let at = u64::try_from(at).unwrap_or(u64::MAX);
    rest.windows(MAGIC.len())
        .enumerate()
        .skip(1)
        .filter(|(_, window)| *window == MAGIC)
        .any(|(start, _)| {
            rest.get(start..).is_some_and(|block| {
                matches!(
                    validate_block(block, max_block_bytes),
                    Ok(valid) if valid.write_start > at
                )
            })
        })
}

struct BlockSlice<'a> {
    payload: &'a [u8],
    count: usize,
    size: usize,
    write_start: u64,
}

fn validate_block(bytes: &[u8], max_block_bytes: usize) -> Result<BlockSlice<'_>, bool> {
    let (fields, rest) = bytes.split_at_checked(FIELDS_BYTES).ok_or(false)?;
    let (magic, after) = fields.split_first_chunk::<4>().ok_or(false)?;
    let (&[version, r0, r1, r2], after) = after.split_first_chunk::<4>().ok_or(false)?;
    let (length, after) = after.split_first_chunk::<4>().ok_or(false)?;
    let (count, after) = after.split_first_chunk::<4>().ok_or(false)?;
    let (write_start, _) = after.split_first_chunk::<8>().ok_or(false)?;
    if *magic != MAGIC || [r0, r1, r2] != [0, 0, 0] {
        return Err(false);
    }
    let payload_length = usize::try_from(u32::from_be_bytes(*length)).map_err(|_| false)?;
    if version != VERSION {
        return Err(true);
    }
    let (stored, rest) = rest.split_at_checked(CHECKSUM_BYTES).ok_or(false)?;
    let size = HEADER_BYTES.checked_add(payload_length).ok_or(false)?;
    if size > max_block_bytes {
        return Err(false);
    }
    let payload = rest.get(..payload_length).ok_or(false)?;
    let mut expected = [0_u8; CHECKSUM_BYTES];
    for (slot, byte) in expected.iter_mut().zip(crc(fields, payload).to_be_bytes()) {
        *slot = byte;
    }
    if expected != *stored {
        return Err(false);
    }
    let count = usize::try_from(u32::from_be_bytes(*count)).map_err(|_| false)?;
    if !validate_records(payload, count) {
        return Err(false);
    }
    Ok(BlockSlice {
        payload,
        count,
        size,
        write_start: u64::from_be_bytes(*write_start),
    })
}

fn header_counts(header: &[u8]) -> Option<(usize, usize)> {
    let (_, after) = header.split_first_chunk::<8>()?;
    let (length, after) = after.split_first_chunk::<4>()?;
    let (count, _) = after.split_first_chunk::<4>()?;
    let payload_len = usize::try_from(u32::from_be_bytes(*length)).ok()?;
    let count = usize::try_from(u32::from_be_bytes(*count)).ok()?;
    Some((payload_len, count))
}

fn validate_records(mut payload: &[u8], count: usize) -> bool {
    for _ in 0..count {
        let Some((prefix, rest)) = payload.split_first_chunk::<RECORD_PREFIX_BYTES>() else {
            return false;
        };
        let Ok(length) = usize::try_from(u32::from_be_bytes(*prefix)) else {
            return false;
        };
        let Some((_, rest)) = rest.split_at_checked(length) else {
            return false;
        };
        payload = rest;
    }
    payload.is_empty()
}

fn visit_payload<'a, E>(
    mut payload: &'a [u8],
    count: usize,
    visit: &mut impl FnMut(&'a [u8]) -> Result<(), E>,
) -> Result<bool, E> {
    for _ in 0..count {
        let Some((prefix, rest)) = payload.split_first_chunk::<RECORD_PREFIX_BYTES>() else {
            return Ok(false);
        };
        let Ok(length) = usize::try_from(u32::from_be_bytes(*prefix)) else {
            return Ok(false);
        };
        let Some((record, rest)) = rest.split_at_checked(length) else {
            return Ok(false);
        };
        visit(record)?;
        payload = rest;
    }
    Ok(payload.is_empty())
}

fn collect_records(mut payload: &[u8], count: usize) -> Option<Vec<Vec<u8>>> {
    let mut records = Vec::with_capacity(count.min(payload.len()));
    for _ in 0..count {
        let (prefix, rest) = payload.split_first_chunk::<RECORD_PREFIX_BYTES>()?;
        let length = usize::try_from(u32::from_be_bytes(*prefix)).ok()?;
        let (record, rest) = rest.split_at_checked(length)?;
        records.push(record.to_vec());
        payload = rest;
    }
    payload.is_empty().then_some(records)
}
