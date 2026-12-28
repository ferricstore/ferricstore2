//! A finished Flow's image in a cold file (ADR-016): its record's image after
//! a `u32` length, then its history. That is the count of its events and where
//! the last begins, a `u32` each, and the events, each with its own lists; or,
//! from format level 3 on, the count, [`SHARES`] and the history with the lists
//! its events share once (ADR-058).

use super::super::super::command::{Malformed, Reader};
use super::super::super::image;
use super::super::History;
use super::super::events::Shared;

/// Where the start of the last event goes when the lists are there once: no
/// event of a file begins there, so a release before that level refuses the
/// image.
const SHARES: u32 = u32::MAX;

/// The history of an image.
enum Packed<'a> {
    /// The count of events, where the last one begins, and the events.
    Events(u32, u32, &'a [u8]),
    Shared(Shared<'a>),
}

/// An image's record and history.
fn split(bytes: &[u8]) -> Result<(&[u8], Packed<'_>), Malformed> {
    let mut reader = Reader(bytes);
    let record = reader.bin()?;
    let count = u32::from_be_bytes(reader.array()?);
    let last = u32::from_be_bytes(reader.array()?);
    let packed = if last == SHARES {
        let shared = Shared::read(&mut reader)?;
        if !reader.0.is_empty() || shared.count() != count {
            return Err(Malformed);
        }
        Packed::Shared(shared)
    } else {
        Packed::Events(count, last, reader.0)
    };
    Ok((record, packed))
}

/// The Flow a cold image holds, its key included, and its history; a
/// snapshot part carries the image as it is (ADR-022).
pub(in super::super) fn image_parts(bytes: &[u8]) -> Option<(image::Restored, History)> {
    let (record, packed) = split(bytes).ok()?;
    let history = match packed {
        Packed::Events(count, last, events) => History::from_packed(events.to_vec(), count, last)?,
        Packed::Shared(shared) => shared.history(),
    };
    Some((image::decode_one(record)?, history))
}

/// Whether [`image_parts`] reads `bytes`, without building the Flow.
pub(crate) fn validate(bytes: &[u8]) -> bool {
    let Ok((record, packed)) = split(bytes) else {
        return false;
    };
    let fits = match packed {
        Packed::Events(count, last, events) => History::fits(events, count, last),
        Packed::Shared(_) => true,
    };
    fits && image::validate_one(record)
}

/// Appends `history` to an image, its lists once when it `shares` them.
pub(super) fn encode(out: &mut Vec<u8>, history: &History, shares: bool) -> Option<()> {
    if !shares {
        history.encode_packed_into(out);
        return Some(());
    }
    out.extend_from_slice(&history.len().to_be_bytes());
    out.extend_from_slice(&SHARES.to_be_bytes());
    history.encode_shared_into(out)
}
