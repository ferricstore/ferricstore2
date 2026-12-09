//! Direct zero-intermediate history encoding from a live [`WorkflowRecord`]
//! into a stack scratch buffer, avoiding `FlowMeta::default()`,
//! `HistoryEvent` field clones, and temporary heap buffers on the hot path.

use wf_application::commands::flow::history::{HistoryEvent, HistoryKind};
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::Partition;
use wf_domain::workflow::WorkflowRecord;

use super::{History, kind_code};

/// Fixed stack buffer for fast-path history events (typically 20–55 bytes).
struct StackBuf {
    bytes: [u8; 128],
    len: usize,
}

impl StackBuf {
    const fn new() -> Self {
        Self {
            bytes: [0; 128],
            len: 0,
        }
    }

    fn push(&mut self, byte: u8) -> Option<()> {
        let slot = self.bytes.get_mut(self.len)?;
        *slot = byte;
        self.len = self.len.saturating_add(1);
        Some(())
    }

    fn extend(&mut self, slice: &[u8]) -> Option<()> {
        let end = self.len.checked_add(slice.len())?;
        self.bytes.get_mut(self.len..end)?.copy_from_slice(slice);
        self.len = end;
        Some(())
    }

    fn varint(&mut self, mut value: u64) -> Option<()> {
        loop {
            let [low, ..] = value.to_le_bytes();
            let byte = low & 0x7F;
            value >>= 7;
            if value == 0 {
                return self.push(byte);
            }
            self.push(byte | 0x80)?;
        }
    }

    fn bytes(&mut self, value: &[u8]) -> Option<()> {
        self.varint(u64::try_from(value.len()).unwrap_or(u64::MAX))?;
        self.extend(value)
    }

    fn as_slice(&self) -> &[u8] {
        self.bytes.get(..self.len).unwrap_or_default()
    }
}

fn has_extras(meta: &FlowMeta) -> bool {
    !meta.values.is_empty()
        || !meta.value_refs.is_empty()
        || !meta.attributes.is_empty()
        || !meta.state_meta.is_empty()
        || meta.rewound_to.is_some()
}

fn encode_direct(
    out: &mut StackBuf,
    record: &WorkflowRecord,
    priority: u8,
    meta: Option<&FlowMeta>,
    at: u64,
) -> Option<()> {
    let (kind, _, _) = record.latest_event_witness();
    out.push(kind_code(HistoryKind::Event(kind))?)?;
    for number in [
        at,
        record.version(),
        record.fence().get(),
        record.attempts(),
    ] {
        out.varint(number)?;
    }
    out.bytes(record.state())?;
    match record.lease() {
        None => out.push(0)?,
        Some(lease) => {
            out.push(1)?;
            out.bytes(&lease.worker)?;
            out.varint(lease.deadline.get())?;
        }
    }
    let next_run = record
        .next_run_at()
        .map_or(0, |at| at.get().saturating_add(1));
    out.varint(next_run)?;
    out.push(priority)?;
    let (pv, rv, ev) = meta.map_or((1, 1, 1), |m| {
        (m.payload_version, m.result_version, m.error_version)
    });
    out.varint(record.payload().map_or(0, |_| pv))?;
    out.varint(record.result().map_or(0, |_| rv))?;
    out.varint(record.error().map_or(0, |_| ev))?;
    // No retry audit and no extras on the direct path.
    out.push(0)?;
    out.push(0)
}

impl History {
    fn append_encoded(&mut self, encoded: &[u8], cap: u64) {
        let start = self.bytes.len();
        if self.bytes.is_empty() {
            self.bytes.reserve_exact(encoded.len());
        }
        self.bytes.extend_from_slice(encoded);
        self.last_start = u32::try_from(start).unwrap_or(u32::MAX);
        self.count = self.count.saturating_add(1);
        while u64::from(self.count) > cap.max(1) && self.drop_first() {}
    }

    /// Encodes and appends the history event for `record`'s latest version
    /// directly without constructing an intermediate `HistoryEvent` when
    /// `meta` has no JSON extras and the event fits on the stack.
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
            let mut buf = StackBuf::new();
            if encode_direct(&mut buf, record, priority, meta, at).is_some() {
                self.append_encoded(buf.as_slice(), cap);
                return;
            }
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
