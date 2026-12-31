//! The parts a snapshot's bytes are read in: where it starts, and its blocks.

use std::io::Read;

use wf_consensus::group::{NEWEST, OLDEST};
use wf_ports::consensus::log::ConsensusLogError;

use super::{LEVELLED, machine_error, written};

fn read_u16(source: &mut dyn Read) -> Result<u16, ConsensusLogError> {
    let mut number = [0; 2];
    source
        .read_exact(&mut number)
        .map_err(|error| written(&error))?;
    Ok(u16::from_be_bytes(number))
}

/// The format level a snapshot carries, its shard count, and the header byte
/// count consumed. One this release does not read is refused before any shard
/// is asked.
pub(super) fn read_start(source: &mut dyn Read) -> Result<(u16, u16, u64), ConsensusLogError> {
    let first = read_u16(source)?;
    if first != LEVELLED {
        return Ok((OLDEST, first, 2));
    }
    let level = read_u16(source)?;
    if level > NEWEST {
        return Err(machine_error(&format!(
            "the snapshot has format level {level} and this release reads up to {NEWEST}: run a newer release"
        )));
    }
    if level <= OLDEST {
        return Err(machine_error(&format!(
            "the snapshot has invalid levelled format level {level} (must exceed {OLDEST})"
        )));
    }
    Ok((level, read_u16(source)?, 6))
}

fn block_exceeds_limit() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        "snapshot block exceeds limit",
    )
}

/// The next block of a snapshot of which `remaining` bytes are left.
pub(super) fn read_block(source: &mut dyn Read, remaining: &mut u64) -> std::io::Result<Vec<u8>> {
    let mut length = [0; 4];
    source.read_exact(&mut length)?;
    *remaining = remaining.checked_sub(4).ok_or_else(block_exceeds_limit)?;
    let raw = u32::from_be_bytes(length);
    let len_u64 = u64::from(raw);
    let length = usize::try_from(raw).map_err(|_| block_exceeds_limit())?;
    if len_u64 > *remaining {
        return Err(block_exceeds_limit());
    }
    *remaining = remaining.saturating_sub(len_u64);
    let mut block = Vec::with_capacity(length.min(1024 * 1024));
    source.take(len_u64).read_to_end(&mut block)?;
    if block.len() != length {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "snapshot block truncated",
        ));
    }
    Ok(block)
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, ErrorKind};

    use super::read_block;

    #[test]
    fn rejects_block_exceeding_remaining_and_truncated_stream() {
        for (raw_len, mut remaining) in [(u32::MAX, 16), (17, 20), (1024, 16)] {
            let bytes = raw_len.to_be_bytes();
            let err = read_block(&mut Cursor::new(&bytes), &mut remaining).err();
            assert_eq!(err.map(|e| e.kind()), Some(ErrorKind::InvalidData));
        }
        let mut body = u32::MAX.to_be_bytes().to_vec();
        body.extend_from_slice(b"short");
        let mut remaining = u64::MAX;
        let err = read_block(&mut Cursor::new(&body), &mut remaining).err();
        assert_eq!(err.map(|e| e.kind()), Some(ErrorKind::UnexpectedEof));
    }
}
