//! A run of after-images holding the same payload, logged with it once
//! (perf note P1), as Elixir logs a batch's shared payload once per
//! command: `RUN`, the payload, the count, then each after-image's
//! partition and its image with the payload field written as
//! [`image::SHARED_PAYLOAD`]. It reads back as a group of after-images, so
//! replay and replicas apply what the shard did.

use wf_application::commands::queue::Partition;

use super::super::image;
use super::parts::split_groups;
use super::{Logged, Malformed, RUN, Reader, bin};

/// The round's changes as log records, each run of after-images holding
/// one payload as one record of at most `max_bytes` (a single change's
/// record may be larger, as before).
#[cfg(test)]
pub(crate) fn records(logged: &[Logged], max_bytes: usize) -> Option<Vec<Vec<u8>>> {
    let mut records = Vec::with_capacity(logged.len());
    let mut rest = logged;
    while let Some((first, tail)) = rest.split_first() {
        let length = run(rest, max_bytes);
        if length > 1 {
            let (shared, after) = rest.split_at_checked(length)?;
            records.push(encode(shared)?);
            rest = after;
        } else {
            #[cfg(test)]
            if matches!(first, Logged::Raw(_)) {
                raw_clones::bump();
            }
            records.push(first.encode()?);
            rest = tail;
        }
    }
    Some(records)
}

/// Test seam: how many already-encoded `Logged::Raw` buffers [`records`]
/// cloned on this thread, so a test can tell a clone from a move.
#[cfg(test)]
pub(crate) mod raw_clones {
    use std::cell::Cell;

    thread_local! {
        static CLONED: Cell<usize> = const { Cell::new(0) };
    }

    pub(super) fn bump() {
        CLONED.with(|count| count.set(count.get().saturating_add(1)));
    }

    /// The clones so far on this thread, and back to none.
    pub(crate) fn take() -> usize {
        CLONED.with(|count| count.replace(0))
    }
}

/// Consumes `logged` into log records, moving already-encoded [`Logged::Raw`]
/// buffers directly without re-encoding or cloning; a group larger than
/// `max_bytes` goes as several (ADR-055).
pub(crate) fn take_records(logged: Vec<Logged>, max_bytes: usize) -> Option<Vec<Vec<u8>>> {
    let logged = split_groups(logged, max_bytes)?;
    if !logged
        .iter()
        .any(|change| matches!(change, Logged::Put { .. }))
    {
        let mut out = Vec::with_capacity(logged.len());
        for change in logged {
            match change {
                Logged::Raw(bytes) => out.push(bytes),
                other => out.push(other.encode()?),
            }
        }
        return Some(out);
    }
    let mut out = Vec::with_capacity(logged.len());
    let mut index = 0_usize;
    let mut items = logged;
    while index < items.len() {
        let slice = items.get(index..)?;
        let length = run(slice, max_bytes);
        if length > 1 {
            let end = index.checked_add(length)?;
            out.push(encode(items.get(index..end)?)?);
            index = end;
        } else {
            let slot = items.get_mut(index)?;
            let taken = std::mem::replace(slot, Logged::Raw(Vec::new()));
            match taken {
                Logged::Raw(bytes) => out.push(bytes),
                other => out.push(other.encode()?),
            }
            index = index.saturating_add(1);
        }
    }
    Some(out)
}

/// A change's payload when it is an after-image holding one.
fn payload(change: &Logged) -> Option<&[u8]> {
    match change {
        Logged::Put { image, .. } => image::payload_split(image).map(|(_, payload, _)| payload),
        _ => None,
    }
}

/// How many changes from the first hold its payload, their record within
/// `max_bytes`.
fn run(changes: &[Logged], max_bytes: usize) -> usize {
    let Some(shared) = changes.first().and_then(payload) else {
        return 1;
    };
    let mut bytes = shared.len().saturating_add(9);
    let mut length = 0_usize;
    for change in changes {
        let Logged::Put { partition, image } = change else {
            break;
        };
        if payload(change) != Some(shared) {
            break;
        }
        let size = image
            .len()
            .saturating_sub(shared.len())
            .saturating_add(partition.name().len())
            .saturating_add(8);
        if length > 0 && bytes.saturating_add(size) > max_bytes {
            break;
        }
        bytes = bytes.saturating_add(size);
        length = length.saturating_add(1);
    }
    length.max(1)
}

/// The run's record, in a buffer of its exact size (ADR-032). Each image
/// holds the run's payload as `1`, its length and its bytes, and is logged
/// with the one-byte mark in their place, so the size follows from the
/// lengths and each image is split once, as it is written.
fn encode(run: &[Logged]) -> Option<Vec<u8>> {
    let shared = run.first().and_then(payload)?;
    // The tag, the payload as a binary, and the count.
    let mut size = shared.len().checked_add(9)?;
    for change in run {
        let Logged::Put { partition, image } = change else {
            return None;
        };
        let elided = image.len().checked_sub(shared.len())?.checked_sub(4)?;
        size = size
            .checked_add(partition.name().len())?
            .checked_add(elided)?
            .checked_add(8)?;
    }
    let mut out = Vec::with_capacity(size);
    out.push(RUN);
    bin(&mut out, shared)?;
    out.extend_from_slice(&u32::try_from(run.len()).ok()?.to_be_bytes());
    for change in run {
        let Logged::Put { partition, image } = change else {
            return None;
        };
        let (head, _, tail) = image::payload_split(image)?;
        bin(&mut out, partition.name())?;
        let length = head.len().saturating_add(1).saturating_add(tail.len());
        out.extend_from_slice(&u32::try_from(length).ok()?.to_be_bytes());
        out.extend_from_slice(head);
        out.push(image::SHARED_PAYLOAD);
        out.extend_from_slice(tail);
    }
    Some(out)
}

/// A run's after-images, payload put back.
pub(super) fn decode(reader: &mut Reader<'_>) -> Result<Logged, Malformed> {
    let shared = reader.bin()?;
    let count = u32::from_be_bytes(reader.array()?);
    let mut changes = Vec::new();
    for _ in 0..count {
        let partition = Partition::parse(reader.bin()?);
        let image = image::with_payload(reader.bin()?, shared).ok_or(Malformed)?;
        changes.push(Logged::Put { partition, image });
    }
    if changes.is_empty() {
        return Err(Malformed);
    }
    Ok(Logged::Group(changes))
}

#[cfg(test)]
mod tests;
