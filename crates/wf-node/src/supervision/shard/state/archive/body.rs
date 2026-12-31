//! What a pack has of a Flow (ADR-068, decision 3): the image its cold file
//! had, and the bytes of the values it has by reference, which are another
//! Flow's or shared and may be gone when it is asked for.
//!
//! A body is [`FORM`], the format level the image was written at (`u16`), the
//! image after its `u32` length, and a `u32` count of values, each its
//! reference and its bytes after a `u32` length each. A value that was gone by
//! then is not there.

use wf_application::commands::flow::record::FromPack;
use wf_application::commands::queue::Partition;
use wf_consensus::group::{ARCHIVE, NEWEST};

use super::super::super::command::{Malformed, Reader, bin};
use super::super::super::image;
use super::super::cold::form;
use super::super::retention::ended;
use super::shown::Unshown;

#[cfg(test)]
pub(super) mod tests;

/// The form of a body.
const FORM: u8 = 1;

/// The newest format level that changed how a Flow's image is written. A body
/// says no later one: the level may have risen for something else since, and a
/// release that reads the image is not to be told that it cannot (ADR-069).
const IMAGES: u16 = ARCHIVE;

/// A body, read.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Body<'a> {
    /// The format level its image was written at.
    pub(super) level: u16,
    pub(super) image: &'a [u8],
    /// Each value and its reference.
    pub(super) values: Vec<(&'a [u8], &'a [u8])>,
}

/// The parts of what follows the form.
fn read(mut reader: Reader<'_>) -> Result<Body<'_>, Malformed> {
    let level = u16::from_be_bytes(reader.array()?);
    let image = reader.bin()?;
    let count = u32::from_be_bytes(reader.array()?);
    let mut values = Vec::new();
    for _ in 0..count {
        values.push((reader.bin()?, reader.bin()?));
    }
    let body = Body {
        level,
        image,
        values,
    };
    reader.0.is_empty().then_some(body).ok_or(Malformed)
}

/// The parts of `bytes`.
///
/// # Errors
/// They are no body, or one of a later release.
pub(super) fn parts(bytes: &[u8]) -> Result<Body<'_>, Unshown> {
    let (form, rest) = bytes.split_first().ok_or(Unshown::Damaged)?;
    if *form != FORM {
        return Err(Unshown::Newer);
    }
    let body = read(Reader(rest)).map_err(|_| Unshown::Damaged)?;
    let newer = body.level > NEWEST;
    if newer { Err(Unshown::Newer) } else { Ok(body) }
}

/// What a pack's index says of a Flow, and what its image only names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct About {
    pub(crate) key: (Partition, Vec<u8>),
    pub(crate) flow_type: Vec<u8>,
    pub(crate) state: Vec<u8>,
    pub(crate) created_at_ms: u64,
    pub(crate) finished_at_ms: u64,
    pub(crate) version: u64,
    /// The values it has by reference, its payload's last.
    pub(crate) refs: Vec<Vec<u8>>,
    /// The pack it came back from, and its version then.
    pub(crate) from_pack: Option<FromPack>,
}

/// What `image` says of its Flow; `None` for one that does not read back whole,
/// or whose Flow did not finish.
pub(crate) fn about(image: &[u8]) -> Option<About> {
    if !form::validate(image) {
        return None;
    }
    let record = Reader(image).bin().ok()?;
    let restored = image::decode_one(record)?;
    let record = &restored.record;
    if !ended(record.status()) {
        return None;
    }
    let (mut refs, mut from_pack) = (Vec::new(), None);
    if let Some(meta) = restored.meta {
        refs.extend(meta.value_refs.values().cloned());
        refs.extend(meta.payload_ref);
        from_pack = meta.from_pack.map(|from| *from);
    }
    Some(About {
        flow_type: record.workflow_type().to_vec(),
        state: record.state().to_vec(),
        created_at_ms: record.created_at().get(),
        finished_at_ms: record.updated_at().get(),
        version: record.version(),
        key: (restored.partition, restored.id),
        refs,
        from_pack,
    })
}

/// The body of the Flow of `image`, written by a node that writes `level`, with
/// its `values`; `None` for one that is too long.
pub(crate) fn body(level: u16, image: &[u8], values: &[(Vec<u8>, Vec<u8>)]) -> Option<Vec<u8>> {
    let of_values = |(reference, bytes): &(Vec<u8>, Vec<u8>)| {
        let bytes = reference.len().saturating_add(bytes.len());
        bytes.saturating_add(8)
    };
    let more: usize = values.iter().map(of_values).sum();
    let mut out = Vec::with_capacity(image.len().saturating_add(more).saturating_add(11));
    out.push(FORM);
    out.extend_from_slice(&level.min(IMAGES).to_be_bytes());
    bin(&mut out, image)?;
    out.extend_from_slice(&u32::try_from(values.len()).ok()?.to_be_bytes());
    for (reference, bytes) in values {
        bin(&mut out, reference)?;
        bin(&mut out, bytes)?;
    }
    Some(out)
}
