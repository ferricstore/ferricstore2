//! Block decoding and recovery scanning for the group log.

use super::{CHECKSUM_BYTES, FIELDS_BYTES, HEADER_BYTES, MAGIC, RECORD_PREFIX_BYTES, VERSION};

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

/// The whole valid block `bytes` starts with.
///
/// # Errors
/// Whether they start one in another format version; none that is whole and
/// valid otherwise.
pub(in super::super) fn first(
    bytes: &[u8],
    max_block_bytes: usize,
) -> Result<BlockSlice<'_>, bool> {
    validate_block(bytes, max_block_bytes)
}

/// Where in `bytes` what every block starts with is first.
pub(in super::super) fn magic_in(bytes: &[u8]) -> Option<usize> {
    bytes
        .windows(MAGIC.len())
        .position(|window| *window == MAGIC)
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

/// A whole valid block, at the start of the bytes it was found in.
pub(in super::super) struct BlockSlice<'a> {
    payload: &'a [u8],
    count: usize,
    size: usize,
    write_start: u64,
}

impl<'a> BlockSlice<'a> {
    /// How many records it holds.
    pub(in super::super) const fn count(&self) -> usize {
        self.count
    }

    /// Its bytes, header included.
    pub(in super::super) const fn size(&self) -> usize {
        self.size
    }

    /// Where in its segment the write that holds it began.
    pub(in super::super) const fn write_start(&self) -> u64 {
        self.write_start
    }

    /// Hands `visit` its records; `Ok(true)` when they framed to its end.
    pub(in super::super) fn visit<E>(
        &self,
        visit: &mut impl FnMut(&'a [u8]) -> Result<(), E>,
    ) -> Result<bool, E> {
        visit_payload(self.payload, self.count, visit)
    }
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
