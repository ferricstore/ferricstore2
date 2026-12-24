//! A snapshot body's form (ADR-013): a version byte, the format level when
//! it is a later one (ADR-047), the shard count, the base segment, the stub
//! files it names (ADR-021: a `u64` count, then each one's removal hour and
//! length), then each shard's image as a `u64` length and bytes.

use wf_consensus::group::{NEWEST, OLDEST};

use crate::supervision::shard::image::read::{Items, Unread};
use crate::supervision::shard::state::Captured;

use super::NodeError;

/// Version 16 images (values in the value codec's form, attached
/// references, the references Flows hold and payload references; audit
/// gaps G5, G9, G10, G16)
/// carry each Flow's fields beyond its record (with the
/// policy-indexed names it was written under, term payloads, effects, the
/// governance ledger and kept value versions) and each shard's governance
/// records, its history (with timeout and rewind extras), the shard's
/// shared values, its Flow type policies (ADR-014) and the stubs of its
/// finished Flows on disk (ADR-016); version 17 names the kept value
/// versions on disk of running Flows (ADR-016 phase D); version 18 names
/// stub files instead of holding every stub (ADR-021).
const VERSION: u8 = 18;

/// Version 19 is version 18 with the newest format level the node stored,
/// a `u16`, after the version. A node writes it once it stored a form of a
/// later level than the oldest, such as a released Flow's: an older release
/// refuses the snapshot at its start, not the Flow when it is read.
const LEVELLED: u8 = 19;

/// The `SnapshotFiles` file header (`WFSNAP01`, `id: u64`, `body_len: u64`).
const FILE_MAGIC: &[u8; 8] = b"WFSNAP01";
const FILE_HEADER_BYTES: usize = 24;

/// What a snapshot's body begins with, before the images.
pub(super) struct Head {
    /// The newest format level the node stored.
    pub(super) level: u16,
    pub(super) count: u16,
    pub(super) base: u64,
    /// Stub files, as removal hour and length.
    pub(super) named: Vec<(u64, u64)>,
}

/// The format level after version `version`; malformed for a version or a
/// level this release does not read.
fn level(version: u8, items: &mut Items<'_>) -> Result<u16, Unread> {
    match version {
        VERSION => Ok(OLDEST),
        LEVELLED => {
            let level = items.short()?;
            if level > NEWEST {
                tracing::error!(
                    "the snapshot has format level {level} and this release reads up to \
                     {NEWEST}: run a newer release"
                );
                return Err(Unread::Malformed);
            }
            if level <= OLDEST {
                tracing::error!(
                    "the snapshot has invalid levelled format level {level} (must exceed {OLDEST})"
                );
                return Err(Unread::Malformed);
            }
            Ok(level)
        }
        _ => Err(Unread::Malformed),
    }
}

/// How a snapshot file's header and body version stand to this release.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PrefixCheck {
    /// This release reads the body version and format level.
    Readable,
    /// The body version or format level is newer than this release reads.
    NewerFormat,
    /// The file magic, header length, version, or format level is invalid.
    Invalid,
}

fn check_level(rest: &[u8]) -> PrefixCheck {
    let Some((bytes, _)) = rest.split_first_chunk::<2>() else {
        return PrefixCheck::Invalid;
    };
    let format = u16::from_be_bytes(*bytes);
    if format > NEWEST {
        PrefixCheck::NewerFormat
    } else if format <= OLDEST {
        PrefixCheck::Invalid
    } else {
        PrefixCheck::Readable
    }
}

/// Classifies `prefix` (a snapshot file header and the start of its body) as
/// readable by this release, from a newer format, or structurally invalid.
#[must_use]
pub(crate) fn check_file_prefix(prefix: &[u8]) -> PrefixCheck {
    let Some((header, body)) = prefix.split_first_chunk::<FILE_HEADER_BYTES>() else {
        return PrefixCheck::Invalid;
    };
    if !header.starts_with(FILE_MAGIC) {
        return PrefixCheck::Invalid;
    }
    let Some((&version, rest)) = body.split_first() else {
        return PrefixCheck::Invalid;
    };
    match version {
        VERSION => PrefixCheck::Readable,
        LEVELLED => check_level(rest),
        other if other > LEVELLED => PrefixCheck::NewerFormat,
        _ => PrefixCheck::Invalid,
    }
}

/// Reads what a body begins with; the images follow, each after its length.
pub(super) fn head(items: &mut Items<'_>) -> Result<Head, Unread> {
    let version = items.byte()?;
    let level = level(version, items)?;
    let count = items.short()?;
    let base = items.number()?;
    let named = (0..items.number()?)
        .map(|_| Ok((items.number()?, items.number()?)))
        .collect::<Result<_, _>>()?;
    if count == 0 {
        return Err(Unread::Malformed);
    }
    Ok(Head {
        level,
        count,
        base,
        named,
    })
}

/// Encodes what a body begins with.
pub(super) fn encode_header(
    base: u64,
    named: &[(u64, u64)],
    captured: &[Captured],
) -> Result<Vec<u8>, NodeError> {
    let count = u16::try_from(captured.len()).map_err(|_| NodeError::Capture)?;
    let level = captured.iter().map(|part| part.level).max();
    let mut header = match level {
        Some(level) if level > OLDEST => {
            let [high, low] = level.to_be_bytes();
            vec![LEVELLED, high, low]
        }
        _ => vec![VERSION],
    };
    header.extend_from_slice(&count.to_be_bytes());
    header.extend_from_slice(&base.to_be_bytes());
    let files = u64::try_from(named.len()).map_err(|_| NodeError::Capture)?;
    header.extend_from_slice(&files.to_be_bytes());
    for (hour, length) in named {
        header.extend_from_slice(&hour.to_be_bytes());
        header.extend_from_slice(&length.to_be_bytes());
    }
    Ok(header)
}

#[cfg(test)]
mod tests;
