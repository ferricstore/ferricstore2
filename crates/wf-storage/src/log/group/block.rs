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
use super::record::{Batch, BatchKind};

mod decode;
mod pieces;

pub(super) use decode::{Scanned, ValidPrefix, read, scan, scan_valid, verify_whole, visit_valid};
use pieces::{BlockPlan, Builder};
pub(super) use pieces::{Encoded, IN_PLACE_BYTES, Scratch};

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

/// Plans consecutive blocks covering `batches` up to `max_block_bytes` per
/// block in O(batches), returning `(copied_bytes, total_encoded_bytes)` so the
/// writer can decide whether to rotate before copying or computing CRC32.
pub(super) fn plan_write(
    batches: &[Batch],
    max_block_bytes: usize,
    scratch: &mut Scratch,
) -> Result<(usize, u64), GroupLogError> {
    let blocks = &mut scratch.blocks;
    blocks.clear();
    let mut first_batch = 0_usize;
    let mut payload = 0_usize;
    let mut records = 0_usize;
    let mut copied = 0_usize;
    let mut total_payload = 0_u64;
    for (index, batch) in batches.iter().enumerate() {
        copied = copied.saturating_add(batch.copied_bytes());
        let joined = HEADER_BYTES
            .checked_add(payload)
            .and_then(|bytes| bytes.checked_add(batch.payload_bytes))
            .ok_or(GroupLogError::TooLarge)?;
        if records > 0 && joined > max_block_bytes {
            blocks.push(BlockPlan {
                first_batch,
                end_batch: index,
                records,
                payload,
            });
            total_payload = total_payload
                .checked_add(u64::try_from(payload).map_err(|_| GroupLogError::TooLarge)?)
                .ok_or(GroupLogError::TooLarge)?;
            first_batch = index;
            records = 0;
            payload = 0;
        }
        payload = payload
            .checked_add(batch.payload_bytes)
            .ok_or(GroupLogError::TooLarge)?;
        records = records
            .checked_add(batch.records)
            .ok_or(GroupLogError::TooLarge)?;
    }
    if records > 0 {
        blocks.push(BlockPlan {
            first_batch,
            end_batch: batches.len(),
            records,
            payload,
        });
        total_payload = total_payload
            .checked_add(u64::try_from(payload).map_err(|_| GroupLogError::TooLarge)?)
            .ok_or(GroupLogError::TooLarge)?;
    }
    let headers = blocks
        .len()
        .checked_mul(HEADER_BYTES)
        .ok_or(GroupLogError::TooLarge)?;
    let headers_u64 = u64::try_from(headers).map_err(|_| GroupLogError::TooLarge)?;
    let total = total_payload
        .checked_add(headers_u64)
        .ok_or(GroupLogError::TooLarge)?;
    Ok((copied.saturating_add(headers), total))
}

/// Encodes already-planned batches (`scratch.blocks`) into `scratch` for a
/// write beginning at `write_start` in its segment, recording where each batch
/// landed in `scratch.placed`.
pub(super) fn encode_planned<'a>(
    batches: &'a [Batch],
    copied: usize,
    write_start: u64,
    scratch: &'a mut Scratch,
) -> Result<Encoded<'a>, GroupLogError> {
    scratch.placed.clear();
    scratch.placed.reserve(batches.len());
    let mut write = Builder::new(&mut scratch.buffer, copied);
    for &plan in &scratch.blocks {
        let slice = batches
            .get(plan.first_batch..plan.end_batch)
            .unwrap_or_default();
        let block_start = write.written();
        let mut taken = 0_usize;
        for batch in slice {
            scratch.placed.push((
                block_start,
                u32::try_from(taken).map_err(|_| GroupLogError::TooLarge)?,
            ));
            taken = taken
                .checked_add(batch.records)
                .ok_or(GroupLogError::TooLarge)?;
        }
        push_block(slice, (plan.records, plan.payload, write_start), &mut write)?;
    }
    Ok(write.finish())
}

#[cfg(test)]
pub(super) fn encode_into<'a>(
    batches: &'a [Batch],
    max_block_bytes: usize,
    write_start: u64,
    scratch: &'a mut Scratch,
) -> Result<Encoded<'a>, GroupLogError> {
    let (copied, _) = plan_write(batches, max_block_bytes, scratch)?;
    encode_planned(batches, copied, write_start, scratch)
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

fn push_slice<'rec>(
    slice: &'rec [u8],
    write: &mut Builder<'_, 'rec>,
    hasher: &mut crc32fast::Hasher,
    unhashed: &mut usize,
) -> Result<(), GroupLogError> {
    let length = u32::try_from(slice.len()).map_err(|_| GroupLogError::TooLarge)?;
    write.buffer.extend_from_slice(&length.to_be_bytes());
    if slice.len() < IN_PLACE_BYTES {
        write.buffer.extend_from_slice(slice);
    } else {
        hasher.update(write.buffer.get(*unhashed..).unwrap_or_default());
        hasher.update(slice);
        write.in_place(slice);
        *unhashed = write.buffer.len();
    }
    Ok(())
}

fn push_batch<'rec>(
    batch: &'rec Batch,
    write: &mut Builder<'_, 'rec>,
    hasher: &mut crc32fast::Hasher,
    unhashed: &mut usize,
) -> Result<(), GroupLogError> {
    match &batch.kind {
        BatchKind::Owned(records) if !batch.has_in_place => {
            for record in records {
                let len = u32::try_from(record.len()).map_err(|_| GroupLogError::TooLarge)?;
                write.buffer.extend_from_slice(&len.to_be_bytes());
                write.buffer.extend_from_slice(record);
            }
        }
        BatchKind::Owned(records) => {
            for record in records {
                push_slice(record, write, hasher, unhashed)?;
            }
        }
        BatchKind::Packed { bytes, lengths } if !batch.has_in_place => {
            let mut rest = bytes.as_slice();
            for &len in lengths {
                let size = usize::try_from(len).map_err(|_| GroupLogError::TooLarge)?;
                let (record, after) = rest.split_at_checked(size).ok_or(GroupLogError::TooLarge)?;
                write.buffer.extend_from_slice(&len.to_be_bytes());
                write.buffer.extend_from_slice(record);
                rest = after;
            }
        }
        BatchKind::Packed { bytes, lengths } => {
            let mut rest = bytes.as_slice();
            for &len in lengths {
                let size = usize::try_from(len).map_err(|_| GroupLogError::TooLarge)?;
                let (record, after) = rest.split_at_checked(size).ok_or(GroupLogError::TooLarge)?;
                push_slice(record, write, hasher, unhashed)?;
                rest = after;
            }
        }
        BatchKind::Framed(bytes) if !batch.has_in_place => write.buffer.extend_from_slice(bytes),
        BatchKind::Framed(bytes) => {
            let mut rest = bytes.as_slice();
            while let Some((prefix, tail)) = rest.split_first_chunk::<RECORD_PREFIX_BYTES>() {
                let size = usize::try_from(u32::from_be_bytes(*prefix))
                    .map_err(|_| GroupLogError::TooLarge)?;
                let (record, after) = tail.split_at_checked(size).ok_or(GroupLogError::TooLarge)?;
                push_slice(record, write, hasher, unhashed)?;
                rest = after;
            }
        }
        BatchKind::Prefixed(records) => {
            push_prefixed(records, batch.has_in_place, write, hasher, unhashed)?;
        }
    }
    Ok(())
}

fn push_prefixed<'rec>(
    records: &'rec [(
        [u8; super::record::PREFIX_BYTES],
        wf_ports::consensus::log::EntryBytes,
    )],
    has_in_place: bool,
    write: &mut Builder<'_, 'rec>,
    hasher: &mut crc32fast::Hasher,
    unhashed: &mut usize,
) -> Result<(), GroupLogError> {
    for (prefix, body) in records {
        let body = body.as_slice();
        let len = prefix.len().saturating_add(body.len());
        let length = u32::try_from(len).map_err(|_| GroupLogError::TooLarge)?;
        write.buffer.extend_from_slice(&length.to_be_bytes());
        write.buffer.extend_from_slice(prefix);
        if !has_in_place || len < IN_PLACE_BYTES {
            write.buffer.extend_from_slice(body);
        } else {
            hasher.update(write.buffer.get(*unhashed..).unwrap_or_default());
            hasher.update(body);
            write.in_place(body);
            *unhashed = write.buffer.len();
        }
    }
    Ok(())
}

fn push_block<'rec>(
    batches: &'rec [Batch],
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
    let mut unhashed = write.buffer.len();
    for batch in batches {
        push_batch(batch, write, &mut hasher, &mut unhashed)?;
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

#[cfg(test)]
mod tests {
    use std::io;

    use super::super::record::RawBatch;
    use super::super::storage::SegmentWriter;
    use super::{IN_PLACE_BYTES, Scratch, encode_into};

    #[derive(Default)]
    struct Capture(Vec<u8>);

    impl SegmentWriter for Capture {
        fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
            self.0.extend_from_slice(bytes);
            Ok(())
        }
        fn sync(&mut self) -> io::Result<()> {
            Ok(())
        }
        fn seal(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn frame(records: &[Vec<u8>]) -> Vec<u8> {
        let mut out = Vec::new();
        for rec in records {
            let len = u32::try_from(rec.len()).unwrap_or(u32::MAX);
            out.extend_from_slice(&len.to_be_bytes());
            out.extend_from_slice(rec);
        }
        out
    }

    #[test]
    fn framed_batch_is_byte_identical_to_owned_batch_short_and_in_place() -> Result<(), String> {
        let limits = (1024 * 1024, 4 * 1024 * 1024);
        let cases = [
            vec![b"alpha".to_vec(), b"".to_vec(), b"beta-gamma".to_vec()],
            vec![
                b"head".to_vec(),
                vec![0xAB; IN_PLACE_BYTES + 17],
                b"tail".to_vec(),
            ],
        ];
        for (idx, records) in cases.into_iter().enumerate() {
            let owned = [RawBatch::Owned(records.clone())
                .validate(limits.0, limits.1)
                .map_err(|e| format!("owned {idx}: {e}"))?];
            let framed = [RawBatch::Framed(frame(&records))
                .validate(limits.0, limits.1)
                .map_err(|e| format!("framed {idx}: {e}"))?];
            let mut s1 = Scratch::default();
            let mut s2 = Scratch::default();
            let e1 = encode_into(&owned, limits.1, 128, &mut s1).map_err(|e| e.to_string())?;
            let e2 = encode_into(&framed, limits.1, 128, &mut s2).map_err(|e| e.to_string())?;
            let (mut c1, mut c2) = (Capture::default(), Capture::default());
            e1.write_to(&mut c1).map_err(|e| e.to_string())?;
            e2.write_to(&mut c2).map_err(|e| e.to_string())?;
            assert_eq!(c1.0, c2.0);
        }
        assert!(
            RawBatch::Framed(Vec::new())
                .validate(limits.0, limits.1)
                .is_err()
        );
        assert!(
            RawBatch::Framed(vec![0, 0, 0, 5, 1, 2])
                .validate(limits.0, limits.1)
                .is_err()
        );
        assert!(
            RawBatch::Framed(vec![0, 0, 0, 1, 9, 9])
                .validate(limits.0, limits.1)
                .is_err()
        );
        Ok(())
    }
}
