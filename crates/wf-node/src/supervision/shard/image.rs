//! Snapshot images of shard state (ADR-013).
//!
//! An image is a `u64` record count, then each record in creation order: its
//! partition, id and priority, then every field of the domain record. Decoding
//! rebuilds each record through `restore_record`, so a value the domain would
//! not accept fails the decode instead of entering a shard. Layout follows the
//! log records: binaries are a `u32` length and bytes, options a `0`/`1` byte
//! then the value, integers big-endian. A record ends with `0`, or `1` and
//! its fields beyond the lifecycle record (ADR-014, [`meta`]), then `0`, or
//! `1` and its history events ([`history`]), or `2` and its history with the
//! lists its events share once (ADR-058). An image is written in blocks
//! ([`cut`]) and read item by item ([`read`]), never whole (ADR-054).

pub(crate) mod blocks;
pub(crate) mod cut;
mod history;
mod holdings;
pub(crate) mod listed;
mod meta;
mod one;
pub(crate) mod project;
pub(crate) mod read;
mod stored;
mod validate;
mod values;
#[cfg(test)]
pub(crate) mod whole;

pub(crate) use holdings::{Holding, HoldingEntry, encode as encode_holdings};
pub(crate) use meta::{Kept, kept_bytes, value_bytes};
pub(crate) use one::{
    KINDS, SHARED as SHARED_PAYLOAD, decode_one, decode_one_with, encode_one, event_kind_code,
    payload_split, peek_arrival, with_payload,
};
pub(crate) use stored::{Stored, StoredEntry, encode as encode_stored};
pub(crate) use validate::{Checker, validate_one};
pub(crate) use values::Current;

use wf_application::commands::flow::history::HistoryEvent;
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::Partition;
use wf_domain::lease::{Lease, LeaseToken};
use wf_domain::workflow::admission::{AdmissionLimits, MAX_INLINE_BYTES};
use wf_domain::workflow::restoration::{WorkflowRecordData, restore_record};
use wf_domain::workflow::{ValueSlot, WorkflowRecord};
use wf_storage::cold::Location;
use wf_types::identity::RecordId;
use wf_types::version::{Fence, TimestampMillis};

use super::command::{Malformed, Reader, bin, optional_bin, optional_u64};
use super::state::events::{History, Shared};
use cut::Cut;

/// What stands before a history whose lists are there once.
pub(crate) const SHARES: u8 = 2;

/// One record of an image, ready to store in a shard.
pub(crate) struct Restored {
    pub(crate) partition: Partition,
    pub(crate) id: Vec<u8>,
    pub(crate) priority: u8,
    pub(crate) record: WorkflowRecord,
    pub(crate) meta: Option<FlowMeta>,
    /// A snapshot image's whole history, or the events a logged change adds.
    pub(crate) history: Option<Carried>,
}

/// The history an image carries.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Carried {
    /// Each event with its own lists.
    Events(Vec<HistoryEvent>),
    /// The lists once, as from format level 3 on a snapshot may (ADR-058).
    Shared(History),
}

impl Carried {
    /// Every event, oldest first.
    pub(crate) fn events(self) -> Vec<HistoryEvent> {
        match self {
            Self::Events(events) => events,
            Self::Shared(history) => history.events(),
        }
    }
}

fn write_five_u64(out: &mut Vec<u8>, values: [u64; 5]) {
    let mut buf = [0_u8; 40];
    for (slot, value) in buf.as_chunks_mut::<8>().0.iter_mut().zip(values) {
        *slot = value.to_be_bytes();
    }
    out.extend_from_slice(&buf);
}

fn write_witness(out: &mut Vec<u8>, kind: u8, version: u64, fence: u64, empty_tail: bool) {
    let [v0, v1, v2, v3, v4, v5, v6, v7] = version.to_be_bytes();
    let [f0, f1, f2, f3, f4, f5, f6, f7] = fence.to_be_bytes();
    if empty_tail {
        out.extend_from_slice(&[
            kind, v0, v1, v2, v3, v4, v5, v6, v7, f0, f1, f2, f3, f4, f5, f6, f7, 0, 0,
        ]);
    } else {
        out.extend_from_slice(&[
            kind, v0, v1, v2, v3, v4, v5, v6, v7, f0, f1, f2, f3, f4, f5, f6, f7,
        ]);
    }
}

/// Appends one record; `None` when a field is longer than `u32::MAX` or its
/// event kind has no code.
pub(crate) fn encode_record(
    out: &mut Vec<u8>,
    partition: &Partition,
    id: &[u8],
    priority: u8,
    (record, flow_meta, events): Parts<'_>,
    kept: Kept<'_>,
) -> Option<()> {
    bin(out, partition.name())?;
    bin(out, id)?;
    out.push(priority);
    bin(out, record.workflow_type())?;
    bin(out, record.state())?;
    write_five_u64(
        out,
        [
            record.version(),
            record.fence().get(),
            record.attempts(),
            record.created_at().get(),
            record.updated_at().get(),
        ],
    );
    optional_u64(out, record.next_run_at().map(TimestampMillis::get));
    optional_bin(out, record.run_state())?;
    match record.lease() {
        None => out.push(0),
        Some(lease) => {
            out.push(1);
            bin(out, &lease.worker)?;
            bin(out, lease.token.as_bytes())?;
            out.extend_from_slice(&lease.deadline.get().to_be_bytes());
        }
    }
    values::encode(out, record.payload(), kept)?;
    values::encode(out, record.result(), kept)?;
    values::encode(out, record.error(), kept)?;
    let (kind, version, fence) = record.latest_event_witness();
    if flow_meta.is_none() && events.is_none() {
        write_witness(out, event_kind_code(kind), version, fence.get(), true);
        return Some(());
    }
    write_witness(out, event_kind_code(kind), version, fence.get(), false);
    match flow_meta {
        None => out.push(0),
        Some(flow_meta) => {
            out.push(1);
            meta::encode(out, flow_meta, kept)?;
        }
    }
    match events {
        None => out.push(0),
        Some(events) => {
            out.push(1);
            history::encode(out, events)?;
        }
    }
    Some(())
}

/// A record, its fields beyond the lifecycle record, and its history when
/// the image carries it.
pub(crate) type Parts<'a> = (
    &'a WorkflowRecord,
    Option<&'a FlowMeta>,
    Option<&'a [HistoryEvent]>,
);

/// Reads one record; one a logged after-image names its values in takes
/// them from `current`.
fn decode_record(
    reader: &mut Reader<'_>,
    limits: AdmissionLimits,
    current: Option<Current<'_>>,
) -> Result<Restored, Malformed> {
    let partition = Partition::parse(reader.bin()?);
    let id = reader.bin()?.to_vec();
    let priority = reader.u8()?;
    let workflow_type = reader.bin()?.to_vec();
    let state = reader.bin()?.to_vec();
    let [version, fence, attempts, created_at, updated_at] = [
        reader.u64()?,
        reader.u64()?,
        reader.u64()?,
        reader.u64()?,
        reader.u64()?,
    ];
    let next_run_at = reader.optional_u64()?.map(TimestampMillis::new);
    let run_state = reader.optional_bin()?;
    let lease = match reader.u8()? {
        0 => None,
        1 => Some(Lease {
            worker: reader.bin()?.into(),
            token: LeaseToken::from_slice(reader.bin()?).map_err(|_| Malformed)?,
            deadline: TimestampMillis::new(reader.u64()?),
        }),
        _ => return Err(Malformed),
    };
    let key = (&partition, id.as_slice());
    let payload = values::decode(reader, (key, ValueSlot::Payload), current)?;
    let result = values::decode(reader, (key, ValueSlot::Result), current)?;
    let error = values::decode(reader, (key, ValueSlot::Error), current)?;
    let latest_kind = *KINDS.get(usize::from(reader.u8()?)).ok_or(Malformed)?;
    let latest_version = reader.u64()?;
    let latest_fence = Fence::new(reader.u64()?);
    let data = WorkflowRecordData {
        id: RecordId::new(id.clone()).map_err(|_| Malformed)?,
        workflow_type,
        state,
        version,
        fence: Fence::new(fence),
        attempts,
        created_at: TimestampMillis::new(created_at),
        updated_at: TimestampMillis::new(updated_at),
        next_run_at,
        run_state,
        lease,
        payload,
        result,
        error,
        latest_kind,
        latest_version,
        latest_fence,
    };
    let record = restore_record(data, limits).map_err(|_| Malformed)?;
    let meta = match reader.u8()? {
        0 => None,
        1 => Some(meta::decode(reader)?),
        _ => return Err(Malformed),
    };
    let history = match reader.u8()? {
        0 => None,
        1 => Some(Carried::Events(history::decode(reader)?)),
        SHARES => Some(Carried::Shared(Shared::read(reader)?.history())),
        _ => return Err(Malformed),
    };
    Ok(Restored {
        partition,
        id,
        priority,
        record,
        meta,
        history,
    })
}

/// The limits records in an image are decoded under.
fn limits() -> Option<AdmissionLimits> {
    AdmissionLimits::new(MAX_INLINE_BYTES, usize::MAX, 1).ok()
}

/// A Flow type's policy in an image: type, generation and encoded policy.
pub(crate) type Policy = (Vec<u8>, u64, Vec<u8>);

/// A governance record in an image: kind tag, name and stored form.
pub(crate) type Governed = (u8, Vec<u8>, Vec<u8>);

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

fn decode_stub(reader: &mut Reader<'_>) -> Result<StubImage, Malformed> {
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

/// A shared value in a shard image.
pub(crate) struct SharedValue {
    pub(crate) partition: Partition,
    pub(crate) reference: Vec<u8>,
    pub(crate) bytes: Vec<u8>,
    pub(crate) expires_at: Option<u64>,
}

/// A shared value to image: partition, reference, bytes, deadline.
pub(crate) type SharedEntry<'a> = (&'a Partition, &'a [u8], &'a [u8], Option<u64>);

/// Writes the count a section begins with.
pub(crate) fn count(to: &mut impl Cut, items: usize) -> Option<()> {
    let items = u64::try_from(items).ok()?;
    to.out().extend_from_slice(&items.to_be_bytes());
    to.cut()
}

/// Appends the shared-value section after the records.
pub(crate) fn encode_shared(to: &mut impl Cut, values: &[SharedEntry<'_>]) -> Option<()> {
    count(to, values.len())?;
    for (partition, reference, bytes, expires_at) in values {
        let out = to.out();
        bin(out, partition.name())?;
        bin(out, reference)?;
        bin(out, bytes)?;
        optional_u64(out, *expires_at);
        to.cut()?;
    }
    Some(())
}

/// Writes the governance section: kind tag, name and stored form each.
pub(crate) fn encode_governance<'a>(
    to: &mut impl Cut,
    records: impl ExactSizeIterator<Item = (u8, &'a [u8], &'a [u8])>,
) -> Option<()> {
    count(to, records.len())?;
    for (kind, name, value) in records {
        let out = to.out();
        out.push(kind);
        bin(out, name)?;
        bin(out, value)?;
        to.cut()?;
    }
    Some(())
}

/// Writes the policy section: type, generation and encoded policy each.
pub(crate) fn encode_policies(to: &mut impl Cut, policies: &[(&[u8], u64, Vec<u8>)]) -> Option<()> {
    count(to, policies.len())?;
    for (flow_type, generation, policy) in policies {
        let out = to.out();
        bin(out, flow_type)?;
        out.extend_from_slice(&generation.to_be_bytes());
        bin(out, policy)?;
        to.cut()?;
    }
    Some(())
}
