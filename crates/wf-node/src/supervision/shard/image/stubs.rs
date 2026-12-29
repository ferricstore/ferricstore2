//! The finished Flows on disk in an image: where each is, and what a shard
//! needs of it without reading it (ADR-016).

use wf_application::commands::queue::Partition;
use wf_storage::cold::Location;

use super::super::command::{Malformed, Reader, bin};

/// A finished Flow on disk as a shard image keeps it (ADR-016): where its
/// image is, and what its catalog and removal entries need.
pub(crate) struct StubImage {
    pub(crate) partition: Partition,
    pub(crate) id: Vec<u8>,
    pub(crate) location: Location,
    pub(crate) flow_type: Vec<u8>,
    pub(crate) state: Vec<u8>,
    pub(crate) updated_at: u64,
    pub(crate) priority: u8,
    pub(crate) removal: u64,
    pub(crate) history: u64,
    pub(crate) values: u64,
}

/// A stub to image: key, location, type, state, update time, priority,
/// removal time, history and value counts.
pub(crate) type StubEntry<'a> = (
    (&'a Partition, &'a [u8]),
    Location,
    (&'a [u8], &'a [u8]),
    (u64, u8, u64),
    (u64, u64),
);

/// Writes a stub section: a count, then each stub.
pub(crate) fn encode_stubs(out: &mut Vec<u8>, stubs: &[StubEntry<'_>]) -> Option<()> {
    out.extend_from_slice(&u64::try_from(stubs.len()).ok()?.to_be_bytes());
    stubs.iter().try_for_each(|stub| encode_stub(out, stub))
}

/// Writes one stub.
pub(crate) fn encode_stub(
    out: &mut Vec<u8>,
    ((partition, id), location, (flow_type, state), (updated, priority, removal), counts): &StubEntry<'_>,
) -> Option<()> {
    bin(out, partition.name())?;
    bin(out, id)?;
    for number in [location.file, location.offset, u64::from(location.length)] {
        out.extend_from_slice(&number.to_be_bytes());
    }
    bin(out, flow_type)?;
    bin(out, state)?;
    out.extend_from_slice(&updated.to_be_bytes());
    out.push(*priority);
    for number in [*removal, counts.0, counts.1] {
        out.extend_from_slice(&number.to_be_bytes());
    }
    Some(())
}

/// Reads one stub.
pub(super) fn decode_stub(reader: &mut Reader<'_>) -> Result<StubImage, Malformed> {
    let partition = Partition::parse(reader.bin()?);
    let id = reader.bin()?.to_vec();
    let location = Location {
        file: reader.u64()?,
        offset: reader.u64()?,
        length: u32::try_from(reader.u64()?).map_err(|_| Malformed)?,
    };
    Ok(StubImage {
        partition,
        id,
        location,
        flow_type: reader.bin()?.to_vec(),
        state: reader.bin()?.to_vec(),
        updated_at: reader.u64()?,
        priority: reader.u8()?,
        removal: reader.u64()?,
        history: reader.u64()?,
        values: reader.u64()?,
    })
}
