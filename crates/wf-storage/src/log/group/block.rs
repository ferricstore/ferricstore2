//! Block framing for the group log.
//!
//! A block is a 32-byte header followed by its payload. The header is the
//! magic `FWGL`, format version `3`, three zero bytes, the payload length
//! `u32`, the record count `u32`, the offset in its segment where the write
//! that holds the block began `u64`, the CRC32 (IEEE) of those 24 header
//! bytes and the payload, and four zero bytes. The payload is each record
//! as a `u32` length and its bytes. Integers are big-endian.
//!
//! Version 1 sealed blocks with SHA-256; the checksum only has to catch torn
//! and damaged writes, which CRC32 does at a fraction of the cost (ADR-015).
//! Version 2 had no write's offset: written into space set aside, a write's
//! blocks reach the disk in any order, and the offset tells a torn last
//! write from damage (ADR-027). A block header of another version is never
//! this writer's torn write, so recovery refuses it instead of cutting it.

use super::GroupLogError;
use super::record::{Batch, RecordRef};

mod pieces;

use pieces::{Builder, IN_PLACE_BYTES};
pub(super) use pieces::{Encoded, Scratch};

const MAGIC: [u8; 4] = *b"FWGL";
const VERSION: u8 = 3;
const FIELDS_BYTES: usize = 24;
const CHECKSUM_BYTES: usize = 8;
const HEADER_BYTES: usize = FIELDS_BYTES + CHECKSUM_BYTES;
const RECORD_PREFIX_BYTES: usize = 4;

/// Whether records of `lengths` fit in one block of `max_block_bytes`;
/// `None` when the size overflows.
pub(super) fn batch_fits(
    lengths: impl IntoIterator<Item = usize>,
    max_block_bytes: usize,
) -> Option<bool> {
    let payload = lengths.into_iter().try_fold(0_usize, |total, length| {
        total.checked_add(length.checked_add(RECORD_PREFIX_BYTES)?)
    })?;
    Some(payload.checked_add(HEADER_BYTES)? <= max_block_bytes)
}

/// Where a batch's first record went: its block's offset in the encoded
/// bytes, and the record's index in the block.
pub(super) type Placed = (usize, u32);

/// Fills `sizes` with `(records, payload_bytes)` for each block of a write:
/// whole batches, packed up to `max_block_bytes`.
fn block_sizes(
    batches: &[Batch],
    max_block_bytes: usize,
    sizes: &mut Vec<(usize, usize)>,
) -> Result<(), GroupLogError> {
    sizes.clear();
    let mut payload = 0_usize;
    let mut records = 0_usize;
    for batch in batches {
        let batch_bytes = batch.payload_bytes().ok_or(GroupLogError::TooLarge)?;
        let joined = HEADER_BYTES
            .checked_add(payload)
            .and_then(|bytes| bytes.checked_add(batch_bytes))
            .ok_or(GroupLogError::TooLarge)?;
        if records > 0 && joined > max_block_bytes {
            sizes.push((records, payload));
            records = 0;
            payload = 0;
        }
        payload = payload
            .checked_add(batch_bytes)
            .ok_or(GroupLogError::TooLarge)?;
        records = records
            .checked_add(batch.len())
            .ok_or(GroupLogError::TooLarge)?;
    }
    if records > 0 {
        sizes.push((records, payload));
    }
    Ok(())
}

/// Encodes queued batches into `scratch` as consecutive blocks of one write
/// that begins at `write_start` in its segment, packing whole batches into
/// each block up to `max_block_bytes`, and records where each batch went in
/// `scratch.placed`. Short records are copied once into `scratch.buffer`;
/// big records are written in place via vectored I/O.
pub(super) fn encode_into<'a>(
    batches: &'a [Batch],
    max_block_bytes: usize,
    write_start: u64,
    scratch: &'a mut Scratch,
) -> Result<Encoded<'a>, GroupLogError> {
    block_sizes(batches, max_block_bytes, &mut scratch.sizes)?;
    let copied = batches
        .iter()
        .flat_map(Batch::iter)
        .map(|record| {
            let len = record.len();
            let copied = if len < IN_PLACE_BYTES {
                len
            } else if let RecordRef::Prefixed(prefix, _) = record {
                prefix.len()
            } else {
                0
            };
            copied.saturating_add(RECORD_PREFIX_BYTES)
        })
        .fold(0_usize, usize::saturating_add)
        .saturating_add(scratch.sizes.len().saturating_mul(HEADER_BYTES));
    scratch.placed.clear();
    scratch.placed.reserve(batches.len());
    let mut write = Builder::new(&mut scratch.buffer, copied);
    let mut batch_starts = batches.iter().map(Batch::len);
    let mut next_batch = batch_starts.next();
    let mut all = batches.iter().flat_map(Batch::iter);
    for &(count, payload_length) in &scratch.sizes {
        // Each batch starting in this block is placed at its offset.
        let block_start = write.written();
        let mut taken = 0_usize;
        while let Some(length) = next_batch.filter(|_| taken < count) {
            scratch.placed.push((
                block_start,
                u32::try_from(taken).map_err(|_| GroupLogError::TooLarge)?,
            ));
            taken = taken.checked_add(length).ok_or(GroupLogError::TooLarge)?;
            next_batch = batch_starts.next();
        }
        push_block(
            all.by_ref().take(count),
            (count, payload_length, write_start),
            &mut write,
        )?;
    }
    Ok(write.finish())
}

/// The size of the block whose header starts `header` (at least
/// [`HEADER_BYTES`] bytes); `None` when it is not a block header.
pub(super) fn block_size(header: &[u8]) -> Option<usize> {
    let (magic, rest) = header.split_first_chunk::<4>()?;
    let (version, rest) = rest.split_first_chunk::<4>()?;
    let (length, _) = rest.split_first_chunk::<4>()?;
    if *magic != MAGIC || version.first() != Some(&VERSION) {
        return None;
    }
    HEADER_BYTES.checked_add(usize::try_from(u32::from_be_bytes(*length)).ok()?)
}

/// The bytes of a block header.
pub(super) const BLOCK_HEADER_BYTES: usize = HEADER_BYTES;

/// The records of the whole valid block `bytes`; `None` when it is not one.
pub(super) fn read(bytes: &[u8], max_block_bytes: usize) -> Option<Vec<Vec<u8>>> {
    match block(bytes, max_block_bytes) {
        Ok((records, size, _)) if size == bytes.len() => Some(records),
        _ => None,
    }
}

fn push_block<'rec>(
    records: impl Iterator<Item = RecordRef<'rec>>,
    (count, payload_length, write_start): (usize, usize, u64),
    write: &mut Builder<'_, 'rec>,
) -> Result<(), GroupLogError> {
    let payload_length = u32::try_from(payload_length).map_err(|_| GroupLogError::TooLarge)?;
    let count = u32::try_from(count).map_err(|_| GroupLogError::TooLarge)?;
    let [p0, p1, p2, p3] = payload_length.to_be_bytes();
    let [c0, c1, c2, c3] = count.to_be_bytes();
    let [w0, w1, w2, w3, w4, w5, w6, w7] = write_start.to_be_bytes();
    let fields: [u8; FIELDS_BYTES] = [
        MAGIC[0], MAGIC[1], MAGIC[2], MAGIC[3], VERSION, 0, 0, 0, p0, p1, p2, p3, c0, c1, c2, c3,
        w0, w1, w2, w3, w4, w5, w6, w7,
    ];
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&fields);
    write.buffer.extend_from_slice(&fields);
    let checksum_at = write.buffer.len();
    write.buffer.extend_from_slice(&[0; CHECKSUM_BYTES]);
    // The payload is hashed a run of the buffer at a time, so a block of
    // short records is hashed in one call, as when it was all copied.
    let mut unhashed = write.buffer.len();
    for record in records {
        let len = record.len();
        let length = u32::try_from(len).map_err(|_| GroupLogError::TooLarge)?;
        write.buffer.extend_from_slice(&length.to_be_bytes());
        match record {
            RecordRef::Slice(slice) if len < IN_PLACE_BYTES => {
                write.buffer.extend_from_slice(slice);
            }
            RecordRef::Slice(slice) => {
                hasher.update(write.buffer.get(unhashed..).unwrap_or_default());
                hasher.update(slice);
                write.in_place(slice);
                unhashed = write.buffer.len();
            }
            RecordRef::Prefixed(prefix, body) if len < IN_PLACE_BYTES => {
                write.buffer.extend_from_slice(prefix);
                write.buffer.extend_from_slice(body);
            }
            RecordRef::Prefixed(prefix, body) => {
                write.buffer.extend_from_slice(prefix);
                hasher.update(write.buffer.get(unhashed..).unwrap_or_default());
                hasher.update(body);
                write.in_place(body);
                unhashed = write.buffer.len();
            }
        }
    }
    hasher.update(write.buffer.get(unhashed..).unwrap_or_default());
    let checksum = write
        .buffer
        .get_mut(checksum_at..)
        .ok_or(GroupLogError::TooLarge)?;
    for (slot, byte) in checksum.iter_mut().zip(hasher.finalize().to_be_bytes()) {
        *slot = byte;
    }
    Ok(())
}

fn crc(fields: &[u8], payload: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(fields);
    hasher.update(payload);
    hasher.finalize()
}

/// Every complete block's records, where each one is (its block's offset
/// and its index in the block), and the length of the valid prefix.
pub(super) type Scanned = (Vec<Vec<u8>>, Vec<Placed>, usize);

/// Recovers every complete block from `bytes`, one segment; the bytes
/// after the valid prefix are a torn tail: the rest of the last write,
/// whose blocks reach the disk in any order, and space set aside after it.
///
/// # Errors
/// The offset of a damaged block that precedes a block of a later write,
/// or of a whole block in another format version.
pub(super) fn scan(bytes: &[u8], max_block_bytes: usize) -> Result<Scanned, usize> {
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

/// Whether a valid block of a write that began after `at` starts after the
/// first byte of `rest`, the segment from `at`. Only the last write can be
/// torn: the writer syncs each write before the next, so bad bytes before
/// a later write's block were synced, and are damage.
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

/// One parsed position of a segment.
enum Parsed {
    /// A whole valid block: its records, encoded size and where its write
    /// began.
    Block(Vec<Vec<u8>>, usize, u64),
    /// A block header of another format version.
    Foreign,
    /// Not a whole valid block: damage or a torn tail.
    Invalid,
}

/// Parses one block at the start of `bytes`.
fn parse(bytes: &[u8], max_block_bytes: usize) -> Parsed {
    match block(bytes, max_block_bytes) {
        Ok((records, size, write_start)) => Parsed::Block(records, size, write_start),
        Err(foreign) if foreign => Parsed::Foreign,
        Err(_) => Parsed::Invalid,
    }
}

/// A valid block's records, size and where its write began; `Err(true)`
/// for a header that names another version, `Err(false)` otherwise.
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
        // This writer's torn tail carries its own version (the header goes
        // out before the payload), so another version is never a tail.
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
