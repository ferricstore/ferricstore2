//! Direct zero-intermediate history encoding from a live [`WorkflowRecord`]
//! into [`History`], storing short Create -> Claim -> Complete lifecycles
//! inline with zero heap allocation and spilling seamlessly to packed varint
//! bytes when needed.

use std::sync::Arc;

use wf_application::commands::flow::history::{HistoryEvent, HistoryKind, LastLists};
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::Partition;
use wf_domain::workflow::WorkflowRecord;

use super::super::super::image::event_kind_code;
use super::super::tally::Recording;
use super::inline::try_push_inline;
use super::{EncodedHistory, History};

/// Initial capacity reserved when a Flow materializes its packed history stream.
pub(super) const INITIAL_HISTORY_CAP: usize = 128;

#[inline]
pub(super) fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        let [low, ..] = value.to_le_bytes();
        out.push((low & 0x7F) | 0x80);
        value >>= 7;
    }
    let [low, ..] = value.to_le_bytes();
    out.push(low);
}

#[inline]
pub(super) fn write_bytes(out: &mut Vec<u8>, value: &[u8]) {
    write_varint(out, u64::try_from(value.len()).unwrap_or(u64::MAX));
    out.extend_from_slice(value);
}

pub(super) fn has_extras(meta: &FlowMeta) -> bool {
    !meta.values.is_empty()
        || !meta.value_refs.is_empty()
        || !meta.attributes.is_empty()
        || !meta.state_meta.is_empty()
        || meta.rewound_to.is_some()
}

fn encode_direct(
    out: &mut Vec<u8>,
    record: &WorkflowRecord,
    priority: u8,
    meta: Option<&FlowMeta>,
    at: u64,
) {
    let (kind, _, _) = record.latest_event_witness();
    out.push(event_kind_code(kind));
    write_varint(out, at);
    write_varint(out, record.version());
    write_varint(out, record.fence().get());
    write_varint(out, record.attempts());
    write_bytes(out, record.state());
    match record.lease() {
        None => out.push(0),
        Some(lease) => {
            out.push(1);
            write_bytes(out, &lease.worker);
            write_varint(out, lease.deadline.get());
        }
    }
    let next_run = record
        .next_run_at()
        .map_or(0, |at| at.get().saturating_add(1));
    write_varint(out, next_run);
    out.push(priority);
    let (pv, rv, ev) = meta.map_or((1, 1, 1), |m| {
        (m.payload_version, m.result_version, m.error_version)
    });
    write_varint(out, record.payload().map_or(0, |_| pv));
    write_varint(out, record.result().map_or(0, |_| rv));
    write_varint(out, record.error().map_or(0, |_| ev));
    // No retry audit and no extras on the direct path.
    out.extend_from_slice(&[0, 0]);
}

fn push_record_encoded(
    encoded: &mut EncodedHistory,
    record: &WorkflowRecord,
    priority: u8,
    meta: Option<&FlowMeta>,
    cap: u64,
) {
    let at = record.updated_at().get().max(encoded.last_at());
    let start = encoded.bytes.len();
    let lease_extra = record
        .lease()
        .map_or(0, |lease| lease.worker.len().saturating_add(12));
    let needed = 28_usize
        .saturating_add(record.state().len())
        .saturating_add(lease_extra);
    if start == 0 {
        encoded
            .bytes
            .reserve_exact(INITIAL_HISTORY_CAP.max(needed.saturating_add(64)));
    } else if encoded.bytes.capacity().saturating_sub(start) < needed {
        encoded.bytes.reserve(needed);
    }
    encode_direct(&mut encoded.bytes, record, priority, meta, at);
    encoded.last_start = u32::try_from(start).unwrap_or(u32::MAX);
    encoded.count = encoded.count.saturating_add(1);
    while u64::from(encoded.count) > cap.max(1) && encoded.drop_first() {}
}

impl History {
    /// Records `record`'s latest version in `self`: stays inline with zero
    /// heap allocation for short fast-path lifecycles and spills seamlessly
    /// to packed varint bytes otherwise.
    pub(in super::super) fn push_record(
        &mut self,
        record: &WorkflowRecord,
        priority: u8,
        meta: Option<&FlowMeta>,
        place: (&Partition, &LastLists),
        recording: Recording<'_>,
    ) {
        self.push_record_with_worker_arc(record, priority, meta, place, recording, None);
    }

    /// Like [`Self::push_record`], reusing a pre-shared `worker_arc` when
    /// recording a lease claim so arbitrary-length worker names take zero
    /// heap allocations.
    pub(in super::super) fn push_record_with_worker_arc(
        &mut self,
        record: &WorkflowRecord,
        priority: u8,
        meta: Option<&FlowMeta>,
        place: (&Partition, &LastLists),
        mut recording: Recording<'_>,
        worker_arc: Option<&Arc<[u8]>>,
    ) {
        let cap = recording.cap;
        recording.count(HistoryKind::Event(record.latest_event_witness().0));
        if try_push_inline(self, record, priority, meta, cap, worker_arc) {
            return;
        }
        if meta.is_none_or(|m| !has_extras(m)) {
            self.with_encoded(|encoded| push_record_encoded(encoded, record, priority, meta, cap));
            return;
        }
        let defaults = FlowMeta {
            history_max_events: cap,
            ..FlowMeta::default()
        };
        let flow_meta = meta.unwrap_or(&defaults);
        let event = HistoryEvent::of(record, priority, flow_meta, place);
        self.append(&event, cap);
    }
}
