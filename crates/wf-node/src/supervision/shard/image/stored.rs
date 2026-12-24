//! The kept-on-disk section of a snapshot image (ADR-016 phase D), after
//! the holdings: a `u64` count, then per kept version on disk the Flow's
//! partition and id, the version's kind, name and version, and where its
//! bytes are (file, offset, `u32` length). The Flow's own record carries
//! only the versions in memory ([`super::Kept::Resident`]).

use wf_application::commands::flow::record::RetainedKey;
use wf_application::commands::queue::Partition;
use wf_storage::cold::Location;

use super::super::command::{Malformed, Reader, bin};
use super::count;
use super::cut::Cut;

/// A kept version on disk as an image restores it.
pub(crate) struct Stored {
    pub(crate) partition: Partition,
    pub(crate) id: Vec<u8>,
    pub(crate) kept: RetainedKey,
    pub(crate) location: Location,
}

/// A kept version on disk to image: the Flow's partition and id, the
/// version and where it is.
pub(crate) type StoredEntry<'a> = ((&'a Partition, &'a [u8]), &'a RetainedKey, Location);

/// Writes the section.
pub(crate) fn encode(to: &mut impl Cut, entries: &[StoredEntry<'_>]) -> Option<()> {
    count(to, entries.len())?;
    for ((partition, id), (kind, name, version), location) in entries {
        let out = to.out();
        bin(out, partition.name())?;
        bin(out, id)?;
        out.push(*kind);
        bin(out, name)?;
        out.extend_from_slice(&version.to_be_bytes());
        out.extend_from_slice(&location.file.to_be_bytes());
        out.extend_from_slice(&location.offset.to_be_bytes());
        out.extend_from_slice(&location.length.to_be_bytes());
        to.cut()?;
    }
    Some(())
}

/// Reads one kept version.
pub(super) fn kept(reader: &mut Reader<'_>) -> Result<Stored, Malformed> {
    Ok(Stored {
        partition: Partition::parse(reader.bin()?),
        id: reader.bin()?.to_vec(),
        kept: (reader.u8()?, reader.bin()?.to_vec(), reader.u64()?),
        location: Location {
            file: reader.u64()?,
            offset: reader.u64()?,
            length: u32::from_be_bytes(reader.array()?),
        },
    })
}
