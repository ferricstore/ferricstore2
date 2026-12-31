//! What a pack has of a Flow (ADR-068, decision 3): the image its cold file
//! had, and the bytes of the values it has by reference, which are another
//! Flow's or shared and may be gone when it is asked for.
//!
//! A body is [`FORM`], the format level the image was written at (`u16`), the
//! image after its `u32` length, and a `u32` count of values, each its
//! reference and its bytes after a `u32` length each. A value that was gone by
//! then is not there.

use wf_application::commands::queue::Partition;

use super::super::super::command::{Reader, bin};
use super::super::super::image;
use super::super::cold::form;
use super::super::retention::ended;

#[cfg(test)]
mod tests;

/// The form of a body.
const FORM: u8 = 1;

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
    let mut refs = Vec::new();
    if let Some(meta) = restored.meta {
        refs.extend(meta.value_refs.values().cloned());
        refs.extend(meta.payload_ref);
    }
    Some(About {
        flow_type: record.workflow_type().to_vec(),
        state: record.state().to_vec(),
        created_at_ms: record.created_at().get(),
        finished_at_ms: record.updated_at().get(),
        version: record.version(),
        key: (restored.partition, restored.id),
        refs,
    })
}

/// The body of the Flow of `image`, written at `level`, with its `values`; `None`
/// for one that is too long.
pub(crate) fn body(level: u16, image: &[u8], values: &[(Vec<u8>, Vec<u8>)]) -> Option<Vec<u8>> {
    let of_values = |(reference, bytes): &(Vec<u8>, Vec<u8>)| {
        let bytes = reference.len().saturating_add(bytes.len());
        bytes.saturating_add(8)
    };
    let more: usize = values.iter().map(of_values).sum();
    let mut out = Vec::with_capacity(image.len().saturating_add(more).saturating_add(11));
    out.push(FORM);
    out.extend_from_slice(&level.to_be_bytes());
    bin(&mut out, image)?;
    out.extend_from_slice(&u32::try_from(values.len()).ok()?.to_be_bytes());
    for (reference, bytes) in values {
        bin(&mut out, reference)?;
        bin(&mut out, bytes)?;
    }
    Some(out)
}
