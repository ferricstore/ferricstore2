//! One record alone: a logged after-image or a cold file's record.

use wf_domain::history::EventKind;
use wf_domain::workflow::admission::{AdmissionLimits, MAX_INLINE_BYTES};

use super::super::command::Reader;
use super::{Current, Kept, Parts, Restored, decode_record, encode_record};
use wf_application::commands::queue::Partition;

/// Event kinds by their byte code; a kind missing here cannot be imaged.
pub(crate) const KINDS: [EventKind; 14] = [
    EventKind::Created,
    EventKind::Claimed,
    EventKind::Transitioned,
    EventKind::StepContinued,
    EventKind::Completed,
    EventKind::Failed,
    EventKind::Retry,
    EventKind::LeaseExtended,
    EventKind::Cancelled,
    EventKind::ChildCompleted,
    EventKind::ChildFailed,
    EventKind::ChildCancelled,
    EventKind::ChildrenCancelled,
    EventKind::ChildrenSpawned,
];

/// Direct O(1) byte code for a domain [`EventKind`], matching [`KINDS`].
pub(crate) const fn event_kind_code(kind: EventKind) -> u8 {
    match kind {
        EventKind::Created => 0,
        EventKind::Claimed => 1,
        EventKind::Transitioned => 2,
        EventKind::StepContinued => 3,
        EventKind::Completed => 4,
        EventKind::Failed => 5,
        EventKind::Retry => 6,
        EventKind::LeaseExtended => 7,
        EventKind::Cancelled => 8,
        EventKind::ChildCompleted => 9,
        EventKind::ChildFailed => 10,
        EventKind::ChildCancelled => 11,
        EventKind::ChildrenCancelled => 12,
        EventKind::ChildrenSpawned => 13,
    }
}

fn value_estimate(value: Option<&wf_domain::workflow::FlowValue>) -> usize {
    match value {
        None => 1,
        Some(wf_domain::workflow::FlowValue::Bytes(bytes)) => bytes.len().saturating_add(5),
        Some(wf_domain::workflow::FlowValue::OnDisk(_)) => 25,
    }
}

fn estimate_one_len(partition: &Partition, id: &[u8], (record, meta, events): Parts<'_>) -> usize {
    let base = 128_usize
        .saturating_add(partition.name().len())
        .saturating_add(id.len())
        .saturating_add(record.workflow_type().len())
        .saturating_add(record.state().len())
        .saturating_add(record.run_state().map_or(0, <[u8]>::len))
        .saturating_add(value_estimate(record.payload()))
        .saturating_add(value_estimate(record.result()))
        .saturating_add(value_estimate(record.error()));
    let meta_est = if meta.is_some() { 192_usize } else { 0 };
    let events_est = events.map_or(0, |list| list.len().saturating_mul(160));
    base.saturating_add(meta_est).saturating_add(events_est)
}

/// Encodes one record alone: a logged after-image carries the kept value
/// versions no earlier one logged ([`Kept::Unlogged`]), a cold file all
/// ([`Kept::All`]).
pub(crate) fn encode_one(
    partition: &Partition,
    id: &[u8],
    priority: u8,
    record: Parts<'_>,
    kept: Kept<'_>,
) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(estimate_one_len(partition, id, record));
    encode_record(&mut out, partition, id, priority, record, kept)?;
    Some(out)
}

/// Reads `(flow_type, state, priority)` from the header of a record encoded
/// by [`encode_one`] without decoding the full record or metadata.
pub(crate) fn peek_arrival(bytes: &[u8]) -> Option<(Vec<u8>, Vec<u8>, u8)> {
    let mut reader = Reader(bytes);
    reader.bin().ok()?;
    reader.bin().ok()?;
    let priority = reader.u8().ok()?;
    let flow_type = reader.bin().ok()?.to_vec();
    let state = reader.bin().ok()?.to_vec();
    Some((flow_type, state, priority))
}

/// Decodes a record encoded by [`encode_one`].
pub(crate) fn decode_one(bytes: &[u8]) -> Option<Restored> {
    decode_one_with(bytes, None)
}

/// Decodes a logged after-image: what it says of the Flow by naming what the
/// Flow has is taken from `current` (ADR-029, ADR-059).
pub(crate) fn decode_one_with(bytes: &[u8], current: Option<&Current<'_>>) -> Option<Restored> {
    let limits = AdmissionLimits::new(MAX_INLINE_BYTES, usize::MAX, 1).ok()?;
    let mut reader = Reader(bytes);
    let restored = decode_record(&mut reader, limits, current).ok()?;
    reader.0.is_empty().then_some(restored)
}

/// Where the payload field of a record encoded by [`encode_one`] starts:
/// after its partition, id, priority, type, state, five integers, next run
/// time, run state and lease, as `decode_record` reads them.
fn payload_at(image: &[u8]) -> Option<usize> {
    let mut reader = Reader(image);
    reader.bin().ok()?;
    reader.bin().ok()?;
    reader.u8().ok()?;
    reader.bin().ok()?;
    reader.bin().ok()?;
    for _ in 0..5 {
        reader.u64().ok()?;
    }
    reader.optional_u64().ok()?;
    if reader.u8().ok()? == 1 {
        reader.bin().ok()?;
    }
    match reader.u8().ok()? {
        0 => {}
        1 => {
            reader.bin().ok()?;
            reader.bin().ok()?;
            reader.u64().ok()?;
        }
        _ => return None,
    }
    image.len().checked_sub(reader.0.len())
}

/// An after-image around its payload (perf note P1): the bytes before the
/// payload field, the payload, and the bytes after it; `None` without one.
pub(crate) fn payload_split(image: &[u8]) -> Option<(&[u8], &[u8], &[u8])> {
    let at = payload_at(image)?;
    let (head, field) = image.split_at_checked(at)?;
    let mut reader = Reader(field);
    if reader.u8().ok()? != 1 {
        return None;
    }
    let payload = reader.bin().ok()?;
    Some((head, payload, reader.0))
}

/// An after-image logged without its payload (its field written as
/// [`SHARED`]) with `payload` put back.
pub(crate) fn with_payload(elided: &[u8], payload: &[u8]) -> Option<Vec<u8>> {
    let at = payload_at(elided)?;
    let (head, field) = elided.split_at_checked(at)?;
    let (&flag, tail) = field.split_first()?;
    if flag != SHARED {
        return None;
    }
    let mut out = Vec::with_capacity(elided.len().saturating_add(payload.len()).saturating_add(4));
    out.extend_from_slice(head);
    out.push(1);
    out.extend_from_slice(&u32::try_from(payload.len()).ok()?.to_be_bytes());
    out.extend_from_slice(payload);
    out.extend_from_slice(tail);
    Some(out)
}

/// The payload field's mark for a payload logged once beside the images.
pub(crate) const SHARED: u8 = 2;
