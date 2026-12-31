//! Numbers, byte strings and checked frames.

use super::{FRAME_BYTES, PackError};

/// Bytes read from the front.
pub(super) struct Reader<'a>(pub(super) &'a [u8]);

impl<'a> Reader<'a> {
    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (first, rest) = self.0.split_first_chunk::<N>()?;
        self.0 = rest;
        Some(*first)
    }

    pub(super) fn int(&mut self) -> Option<u32> {
        self.array().map(u32::from_be_bytes)
    }

    pub(super) fn long(&mut self) -> Option<u64> {
        self.array().map(u64::from_be_bytes)
    }

    /// A length and that many bytes.
    pub(super) fn bytes(&mut self) -> Option<&'a [u8]> {
        let length = usize::try_from(self.int()?).ok()?;
        let (bytes, rest) = self.0.split_at_checked(length)?;
        self.0 = rest;
        Some(bytes)
    }
}

/// A length as a pack writes one.
pub(super) fn int(length: usize) -> Result<u32, PackError> {
    u32::try_from(length).map_err(|_| PackError::Full)
}

/// A length as a pack has it.
pub(super) fn size(length: u32) -> Result<usize, PackError> {
    usize::try_from(length).map_err(|_| PackError::Damaged)
}

/// Writes a length and the bytes.
pub(super) fn put(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), PackError> {
    out.extend_from_slice(&int(bytes.len())?.to_be_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

/// What a frame holds.
pub(super) struct Frame<'a> {
    /// How long it is once it is read.
    pub(super) length: usize,
    /// The bytes as they are stored.
    pub(super) stored: &'a [u8],
}

/// The checksum of a frame: of its lengths too, as one of them says how much
/// memory to take.
fn checksum(length: u32, stored: &[u8]) -> u32 {
    let mut sum = crc32fast::Hasher::new();
    sum.update(&length.to_be_bytes());
    sum.update(stored);
    sum.finalize()
}

/// Writes `stored`, which reads as `length` bytes, in a frame. Returns how much
/// that takes.
pub(super) fn frame(out: &mut Vec<u8>, stored: &[u8], length: usize) -> Result<u32, PackError> {
    let whole = int(stored.len().saturating_add(FRAME_BYTES))?;
    let length = int(length)?;
    out.extend_from_slice(&length.to_be_bytes());
    out.extend_from_slice(&int(stored.len())?.to_be_bytes());
    out.extend_from_slice(&checksum(length, stored).to_be_bytes());
    out.extend_from_slice(stored);
    Ok(whole)
}

/// What follows the frame at the front of `bytes`, and the frame, its checksum
/// compared.
pub(super) fn unframed(bytes: &[u8]) -> Result<(&[u8], Frame<'_>), PackError> {
    let mut reader = Reader(bytes);
    let mut int = || reader.int().ok_or(PackError::Damaged);
    let (length, stored, sum) = (int()?, int()?, int()?);
    let (stored, rest) = reader
        .0
        .split_at_checked(size(stored)?)
        .ok_or(PackError::Damaged)?;
    if checksum(length, stored) != sum {
        return Err(PackError::Damaged);
    }
    let length = size(length)?;
    Ok((rest, Frame { length, stored }))
}
