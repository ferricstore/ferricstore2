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
    match block(bytes, max_block_bytes) {
        Ok((records, size, _)) if size == bytes.len() => Some(records),
        _ => None,
    }
}

/// Every complete block's records, where each one is (its block's offset
/// and its index in the block), and the length of the valid prefix.
pub(in super::super) type Scanned = (Vec<Vec<u8>>, Vec<Placed>, usize);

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
        let (block_records, size) = match parse(rest, max_block_bytes) {
            Parsed::Block(block_records, size, _) => (block_records, size),
            Parsed::Foreign => return Err(offset),
            Parsed::Invalid => {
                if later_write(rest, offset, max_block_bytes) {
                    return Err(offset);
                }
                return Ok((records, placed, offset));
            }
        };
        for index in 0..block_records.len() {
            placed.push((offset, u32::try_from(index).map_err(|_| offset)?));
        }
        records.extend(block_records);
        offset = offset.checked_add(size).ok_or(offset)?;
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
                    parse(block, max_block_bytes),
                    Parsed::Block(_, _, write_start) if write_start > at
                )
            })
        })
}

enum Parsed {
    Block(Vec<Vec<u8>>, usize, u64),
    Foreign,
    Invalid,
}

fn parse(bytes: &[u8], max_block_bytes: usize) -> Parsed {
    match block(bytes, max_block_bytes) {
        Ok((records, size, write_start)) => Parsed::Block(records, size, write_start),
        Err(foreign) if foreign => Parsed::Foreign,
        Err(_) => Parsed::Invalid,
    }
}

fn block(bytes: &[u8], max_block_bytes: usize) -> Result<(Vec<Vec<u8>>, usize, u64), bool> {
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
    let records = records(payload, count).ok_or(false)?;
    Ok((records, size, u64::from_be_bytes(*write_start)))
}

fn records(mut payload: &[u8], count: usize) -> Option<Vec<Vec<u8>>> {
    let mut records = Vec::with_capacity(count.min(payload.len()));
    for _ in 0..count {
        let (prefix, rest) = payload.split_at_checked(RECORD_PREFIX_BYTES)?;
        let length = usize::try_from(u32::from_be_bytes(prefix.try_into().ok()?)).ok()?;
        let (record, rest) = rest.split_at_checked(length)?;
        records.push(record.to_vec());
        payload = rest;
    }
    payload.is_empty().then_some(records)
}
