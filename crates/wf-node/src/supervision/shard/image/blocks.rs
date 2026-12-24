//! A shard image as blocks, for a group snapshot (ADR-018 phase 3): its
//! head (shared values, Flow type policies and governance records), each
//! record on its own, an empty block, then its trailer (stubs, holdings and
//! kept versions on disk). A snapshot carries each shard this way, so
//! neither its capture nor its install holds a shard's whole image; the
//! whole-image layout of a node's own snapshots is the same sections
//! around a count of records.

use wf_application::commands::queue::Partition;

use super::super::command::{Malformed, Reader};
use super::{
    Governed, Holding, Policy, Restored, SharedValue, Stored, StubImage, decode_record,
    decode_stub, holdings, limits, stored,
};

/// The sections before the records.
pub(crate) struct Head {
    pub(crate) shared: Vec<SharedValue>,
    pub(crate) policies: Vec<Policy>,
    pub(crate) governance: Vec<Governed>,
}

/// The sections after the records.
pub(crate) struct Trailer {
    pub(crate) stubs: Vec<StubImage>,
    pub(crate) holdings: Vec<Holding>,
    pub(crate) stored: Vec<Stored>,
}

/// Reads a shared value.
pub(super) fn shared(reader: &mut Reader<'_>) -> Result<SharedValue, Malformed> {
    Ok(SharedValue {
        partition: Partition::parse(reader.bin()?),
        reference: reader.bin()?.to_vec(),
        bytes: reader.bin()?.to_vec(),
        expires_at: reader.optional_u64()?,
    })
}

/// Reads a Flow type's policy.
pub(super) fn policy(reader: &mut Reader<'_>) -> Result<Policy, Malformed> {
    Ok((
        reader.bin()?.to_vec(),
        reader.u64()?,
        reader.bin()?.to_vec(),
    ))
}

/// Reads a governance record.
pub(super) fn governed(reader: &mut Reader<'_>) -> Result<Governed, Malformed> {
    Ok((reader.u8()?, reader.bin()?.to_vec(), reader.bin()?.to_vec()))
}

/// Reads a section: a count and that many items.
fn section<'a, T>(
    reader: &mut Reader<'a>,
    item: impl Fn(&mut Reader<'a>) -> Result<T, Malformed>,
) -> Result<Vec<T>, Malformed> {
    (0..reader.u64()?).map(|_| item(reader)).collect()
}

/// Reads the shared values, policies and governance records.
fn read_head(reader: &mut Reader<'_>) -> Result<Head, Malformed> {
    Ok(Head {
        shared: section(reader, shared)?,
        policies: section(reader, policy)?,
        governance: section(reader, governed)?,
    })
}

/// Reads the stubs, holdings and kept versions on disk.
fn read_trailer(reader: &mut Reader<'_>) -> Result<Trailer, Malformed> {
    Ok(Trailer {
        stubs: section(reader, decode_stub)?,
        holdings: section(reader, holdings::holding)?,
        stored: section(reader, stored::kept)?,
    })
}

/// A head block; `None` unless it is exactly one.
pub(crate) fn head(block: &[u8]) -> Option<Head> {
    let mut reader = Reader(block);
    let head = read_head(&mut reader).ok()?;
    reader.0.is_empty().then_some(head)
}

/// A record block; `None` unless it is exactly one record the domain
/// accepts.
pub(crate) fn record(block: &[u8]) -> Option<Restored> {
    let mut reader = Reader(block);
    let record = decode_record(&mut reader, limits()?, None).ok()?;
    reader.0.is_empty().then_some(record)
}

/// A trailer block; `None` unless it is exactly one.
pub(crate) fn trailer(block: &[u8]) -> Option<Trailer> {
    let mut reader = Reader(block);
    let trailer = read_trailer(&mut reader).ok()?;
    reader.0.is_empty().then_some(trailer)
}
