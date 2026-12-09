//! Direct zero-intermediate history encoding from a live [`WorkflowRecord`]
//! straight into [`History::bytes`], avoiding `FlowMeta::default()`,
//! `HistoryEvent` field clones, temporary stack copies, and per-event
//! reallocations on the Create -> Claim -> Complete hot path.

use wf_application::commands::flow::history::HistoryEvent;
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::Partition;
use wf_domain::workflow::WorkflowRecord;

use super::super::super::image::event_kind_code;
use super::History;

/// Initial capacity reserved on a Flow's first history event: fits the
/// standard 3-event Create -> Claim -> Complete lifecycle (~86 bytes) in a
/// single allocation with zero reallocations before cooling to a stub.
const INITIAL_HISTORY_CAP: usize = 112;

#[inline]
fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    if value < 0x80 {
        let [low, ..] = value.to_le_bytes();
        out.push(low);
        return;
    }
    let mut buf = [0_u8; 10];
    let mut len = 0_usize;
    for slot in &mut buf {
        let [low, ..] = value.to_le_bytes();
        value >>= 7;
        if value == 0 {
            *slot = low & 0x7F;
            len = len.saturating_add(1);
            break;
        }
        *slot = (low & 0x7F) | 0x80;
        len = len.saturating_add(1);
    }
    if let Some(slice) = buf.get(..len) {
        out.extend_from_slice(slice);
    }
}

#[inline]
fn write_bytes(out: &mut Vec<u8>, value: &[u8]) {
    write_varint(out, u64::try_from(value.len()).unwrap_or(u64::MAX));
    out.extend_from_slice(value);
}

fn has_extras(meta: &FlowMeta) -> bool {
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

impl History {
    /// Encodes and appends the history event for `record`'s latest version
    /// directly into `self.bytes` without constructing an intermediate
    /// `HistoryEvent` when `meta` has no JSON extras.
    pub(crate) fn push_record(
        &mut self,
        record: &WorkflowRecord,
        priority: u8,
        meta: Option<&FlowMeta>,
        partition: &Partition,
        cap: u64,
    ) {
        if meta.is_none_or(|m| !has_extras(m)) {
            let at = record.updated_at().get().max(self.last_at());
            let start = self.bytes.len();
            if start == 0 {
                let extra = record
                    .state()
                    .len()
                    .saturating_add(record.lease().map_or(0, |lease| lease.worker.len()));
                self.bytes
                    .reserve_exact(INITIAL_HISTORY_CAP.max(extra.saturating_add(64)));
            }
            encode_direct(&mut self.bytes, record, priority, meta, at);
            self.last_start = u32::try_from(start).unwrap_or(u32::MAX);
            self.count = self.count.saturating_add(1);
            while u64::from(self.count) > cap.max(1) && self.drop_first() {}
            return;
        }
        let defaults = FlowMeta {
            history_max_events: cap,
            ..FlowMeta::default()
        };
        let flow_meta = meta.unwrap_or(&defaults);
        let event = HistoryEvent::of(record, priority, flow_meta, partition);
        self.push(&event, cap);
    }
}
