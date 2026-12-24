//! What a shard image keeps of its finished Flows' stubs (ADR-021), which
//! snapshots write once to stub files: the earliest removal the shard has
//! scheduled, so every stub with an earlier one is gone (a restore skips it),
//! and the stubs written before that left from that removal on, each as its
//! removal and cold location. A stub file chunk is a `u64` count and that many stubs in
//! the stub encoding. A replicated member's finished block (ADR-022) is a
//! finished Flow's removal and cold location, then its cold image as its
//! cold file holds it (the record and its packed history), copied, not
//! decoded and encoded again.

use wf_storage::cold::Location;

use super::super::command::{Malformed, Reader};
use super::{StubImage, decode_stub};

/// A shard's stubs as its image names them.
pub(crate) struct Listed {
    /// The earliest removal the shard had scheduled.
    pub(crate) low: u64,
    /// Stubs in stub files that left since, as removal and location.
    pub(crate) gone: Vec<(u64, Location)>,
}

/// Writes the section, after the governance section.
pub(crate) fn encode(out: &mut Vec<u8>, low: u64, gone: &[(u64, Location)]) -> Option<()> {
    out.extend_from_slice(&low.to_be_bytes());
    out.extend_from_slice(&u64::try_from(gone.len()).ok()?.to_be_bytes());
    for (removal, location) in gone {
        for number in [
            *removal,
            location.file,
            location.offset,
            u64::from(location.length),
        ] {
            out.extend_from_slice(&number.to_be_bytes());
        }
    }
    Some(())
}

/// Reads a stub that left: its removal and location.
pub(super) fn gone(reader: &mut Reader<'_>) -> Result<(u64, Location), Malformed> {
    let removal = reader.u64()?;
    let location = Location {
        file: reader.u64()?,
        offset: reader.u64()?,
        length: u32::try_from(reader.u64()?).map_err(|_| Malformed)?,
    };
    Ok((removal, location))
}

fn decode(reader: &mut Reader<'_>) -> Result<Listed, Malformed> {
    let low = reader.u64()?;
    let gone = (0..reader.u64()?)
        .map(|_| gone(reader))
        .collect::<Result<_, _>>()?;
    Ok(Listed { low, gone })
}

/// Checks a stub that left as [`gone`] reads it.
pub(super) fn validate_gone(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    // `removal`, `file`, `offset`.
    reader.take(24)?;
    u32::try_from(reader.u64()?)
        .map(drop)
        .map_err(|_| Malformed)
}

fn validate_stub(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    reader.bin()?;
    reader.bin()?;
    // `file` (8) + `offset` (8).
    reader.take(16)?;
    u32::try_from(reader.u64()?).map_err(|_| Malformed)?;
    reader.bin()?;
    reader.bin()?;
    // `updated_at` (8) + `priority` (1) + `removal` (8) + `history` (8) + `values` (8).
    reader.take(33)?;
    Ok(())
}

/// Validates a stub file chunk without allocating; returns `true` iff
/// [`stubs`] gives no `None`.
pub(crate) fn validate_chunk(bytes: &[u8]) -> bool {
    let mut reader = Reader(bytes);
    let Ok(count) = reader.u64() else {
        return false;
    };
    for _ in 0..count {
        if validate_stub(&mut reader).is_err() {
            return false;
        }
    }
    reader.0.is_empty()
}

/// The stubs of one stub file chunk, one after another; the last is `None`
/// unless the chunk is exactly a count and that many stubs.
pub(crate) fn stubs(bytes: &[u8]) -> impl Iterator<Item = Option<StubImage>> {
    let mut reader = Reader(bytes);
    let mut left = reader.u64();
    std::iter::from_fn(move || {
        let stub = match left {
            Ok(0) if reader.0.is_empty() => return None,
            Ok(0) | Err(_) => None,
            Ok(count) => {
                left = Ok(count.saturating_sub(1));
                decode_stub(&mut reader).ok()
            }
        };
        if stub.is_none() {
            (reader, left) = (Reader(&[]), Ok(0));
        }
        Some(stub)
    })
}

/// All of [`stubs`], unless there is a `None`.
#[cfg(test)]
pub(crate) fn decode_chunk(bytes: &[u8]) -> Option<Vec<StubImage>> {
    stubs(bytes).collect()
}

/// A section that is a whole block; `None` unless it is exactly one.
pub(crate) fn decode_section(block: &[u8]) -> Option<Listed> {
    let mut reader = Reader(block);
    let listed = decode(&mut reader).ok()?;
    reader.0.is_empty().then_some(listed)
}

/// The bytes of a finished block's identity.
pub(crate) const FINISHED_IDENTITY: usize = 32;

/// Writes a finished block's identity; its cold image follows.
pub(crate) fn encode_finished(out: &mut Vec<u8>, removal: u64, location: Location) {
    for number in [
        removal,
        location.file,
        location.offset,
        u64::from(location.length),
    ] {
        out.extend_from_slice(&number.to_be_bytes());
    }
}

/// A finished block's removal, cold location and cold image; `None` when
/// the identity is cut short.
pub(crate) fn decode_finished(block: &[u8]) -> Option<(u64, Location, &[u8])> {
    let mut reader = Reader(block);
    let removal = reader.u64().ok()?;
    let location = Location {
        file: reader.u64().ok()?,
        offset: reader.u64().ok()?,
        length: u32::try_from(reader.u64().ok()?).ok()?,
    };
    Some((removal, location, reader.0))
}
