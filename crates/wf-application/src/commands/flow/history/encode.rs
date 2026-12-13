//! Direct FSNP typed-list wire encoder for `FLOW.HISTORY` (Wave 11F):
//! encodes `[event_id, fields_map]` entries straight into a single output
//! buffer without constructing intermediate `Term::List` / `Term::Map` /
//! `Term::Bin` trees, producing bytes strictly identical to
//! `Term::List(events.map(event_term)).encode`.

use wf_domain::history::RetryHistory;
use wf_domain::workflow::WorkflowRecord;

use crate::routing::Partition;

use super::super::record::FlowMeta;
use super::super::term::Term;
use super::{EXTRAS, HistoryEvent};

/// Pre-encoded map-entry bytes for one hydrated history value (`payload`,
/// `result`, or `error`), carrying its exact pair count (always 2) and raw
/// `(u32 key_len, key, Term)` bytes ready for direct copy into an event map.
#[derive(Clone, Debug)]
pub struct EncodedValuePair {
    /// Encoded wire bytes of both `(key, value)` map entries.
    pub bytes: Vec<u8>,
}

/// Encodes a `[(&str, Term); 2]` hydrated/omitted value pair into raw FSNP
/// map-entry bytes for direct embedding inside [`encode_history_into`].
#[must_use]
pub fn encode_value_pair_into(pair: &[(&str, Term); 2]) -> Option<EncodedValuePair> {
    let [first, second] = pair;
    let mut bytes = Vec::with_capacity(
        first
            .0
            .len()
            .saturating_add(first.1.encoded_len())
            .saturating_add(second.0.len())
            .saturating_add(second.1.encoded_len())
            .saturating_add(8),
    );
    for (key, value) in pair {
        put_bytes(&mut bytes, key.as_bytes())?;
        value.encode(&mut bytes)?;
    }
    Some(EncodedValuePair { bytes })
}

fn fmt_u64(buf: &mut [u8; 20], mut value: u64) -> &[u8] {
    let mut pos = buf.len();
    loop {
        let digit = u8::try_from(value.checked_rem(10).unwrap_or(0)).unwrap_or(0);
        pos = pos.saturating_sub(1);
        if let Some(slot) = buf.get_mut(pos) {
            *slot = b'0'.wrapping_add(digit);
        }
        value = value.checked_div(10).unwrap_or(0);
        if value == 0 {
            break;
        }
    }
    buf.get(pos..).unwrap_or(b"0")
}

fn put_u32(out: &mut Vec<u8>, len: usize) -> Option<()> {
    out.extend_from_slice(&u32::try_from(len).ok()?.to_be_bytes());
    Some(())
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Option<()> {
    put_u32(out, bytes.len())?;
    out.extend_from_slice(bytes);
    Some(())
}

fn put_bin_term(out: &mut Vec<u8>, bytes: &[u8]) -> Option<()> {
    out.push(4);
    put_bytes(out, bytes)
}

fn put_map_bin(out: &mut Vec<u8>, key: &[u8], value: &[u8]) -> Option<()> {
    put_bytes(out, key)?;
    put_bin_term(out, value)
}

fn put_map_u64_text(out: &mut Vec<u8>, key: &[u8], value: u64) -> Option<()> {
    let mut buf = [0_u8; 20];
    put_map_bin(out, key, fmt_u64(&mut buf, value))
}

fn put_map_ref(
    out: &mut Vec<u8>,
    key: &[u8],
    ref_prefix: &[u8],
    kind: u8,
    id: &[u8],
    version: Option<u64>,
) -> Option<()> {
    put_bytes(out, key)?;
    let Some(version) = version else {
        return put_bin_term(out, b"");
    };
    let mut ver_buf = [0_u8; 20];
    let ver = fmt_u64(&mut ver_buf, version);
    // `<ref_prefix><kind>:<id>:<ver>`
    let total = ref_prefix
        .len()
        .checked_add(2)?
        .checked_add(id.len())?
        .checked_add(1)?
        .checked_add(ver.len())?;
    out.push(4);
    put_u32(out, total)?;
    out.extend_from_slice(ref_prefix);
    out.push(kind);
    out.push(b':');
    out.extend_from_slice(id);
    out.push(b':');
    out.extend_from_slice(ver);
    Some(())
}

fn put_event_id(out: &mut Vec<u8>, at: u64, version: u64) -> Option<()> {
    let mut at_buf = [0_u8; 20];
    let mut ver_buf = [0_u8; 20];
    let at_s = fmt_u64(&mut at_buf, at);
    let ver_s = fmt_u64(&mut ver_buf, version);
    let total = at_s.len().checked_add(1)?.checked_add(ver_s.len())?;
    out.push(4);
    put_u32(out, total)?;
    out.extend_from_slice(at_s);
    out.push(b'-');
    out.extend_from_slice(ver_s);
    Some(())
}

fn put_retry_fields(out: &mut Vec<u8>, retry: &RetryHistory) -> Option<()> {
    let policy = &retry.policy;
    put_map_u64_text(out, b"retry_backoff_base_ms", policy.backoff.base_ms)?;
    put_map_bin(
        out,
        b"retry_backoff_kind",
        policy.backoff.kind.as_str().as_bytes(),
    )?;
    put_map_u64_text(out, b"retry_backoff_max_ms", policy.backoff.max_ms)?;
    put_map_bin(out, b"retry_decision", retry.decision.as_str().as_bytes())?;
    put_map_bin(out, b"retry_exhausted_to", &policy.exhausted_to)?;
    put_map_u64_text(
        out,
        b"retry_jitter_pct",
        u64::from(policy.backoff.jitter_pct),
    )?;
    put_map_u64_text(out, b"retry_max_retries", u64::from(policy.max_retries))?;
    match retry.next_run_at {
        Some(at) => put_map_u64_text(out, b"retry_next_run_at_ms", at.get())?,
        None => put_map_bin(out, b"retry_next_run_at_ms", b"")?,
    }
    put_map_bin(out, b"retry_run_state", &retry.run_state)
}

/// Flow-constant metadata precomputed once per `FLOW.HISTORY` response.
struct FlowPrefix<'a> {
    id: &'a [u8],
    flow_type: &'a [u8],
    created_at_text: [u8; 20],
    created_at_start: usize,
    correlation_id: &'a [u8],
    parent_flow_id: &'a [u8],
    root_flow_id: &'a [u8],
    ref_prefix: Vec<u8>,
}

impl<'a> FlowPrefix<'a> {
    fn new(record: &'a WorkflowRecord, partition: &Partition, meta: &'a FlowMeta) -> Self {
        let id = record.id().as_bytes();
        let mut created_at_text = [0_u8; 20];
        let created_len = fmt_u64(&mut created_at_text, record.created_at().get()).len();
        let created_at_start = created_at_text.len().saturating_sub(created_len);
        let mut ref_prefix = Vec::with_capacity(48);
        ref_prefix.extend_from_slice(b"f:{");
        partition.write_tag(&mut ref_prefix);
        ref_prefix.extend_from_slice(b"}:v:");
        Self {
            id,
            flow_type: record.workflow_type(),
            created_at_text,
            created_at_start,
            correlation_id: meta.correlation_id.as_deref().unwrap_or(b""),
            parent_flow_id: meta.parent_flow_id.as_deref().unwrap_or(b""),
            root_flow_id: meta.root_flow_id.as_deref().unwrap_or(id),
            ref_prefix,
        }
    }

    fn created_at(&self) -> &[u8] {
        self.created_at_text
            .get(self.created_at_start..)
            .unwrap_or(b"0")
    }
}

fn encode_event_into(
    out: &mut Vec<u8>,
    prefix: &FlowPrefix<'_>,
    event: &HistoryEvent,
    hydrated: [Option<&[u8]>; 3],
) -> Option<()> {
    // Outer pair: `[event_id, fields_map]`
    out.push(5);
    put_u32(out, 2)?;
    put_event_id(out, event.at, event.version)?;

    let extras_count = EXTRAS
        .iter()
        .zip(&event.extras)
        .filter(|(_, json)| json.is_some())
        .count();
    let retry_count: usize = if event.retry.is_some() { 9 } else { 0 };
    let value_entries: usize = hydrated
        .iter()
        .filter(|item| item.is_some())
        .count()
        .saturating_mul(2);
    let map_len = 21_usize
        .checked_add(extras_count)?
        .checked_add(retry_count)?
        .checked_add(value_entries)?;

    out.push(6);
    put_u32(out, map_len)?;

    let [payload_ver, result_ver, error_ver] = event.refs;
    let mut at_buf = [0_u8; 20];
    let at_text = fmt_u64(&mut at_buf, event.at);

    put_map_bin(out, b"at", at_text)?;
    put_map_u64_text(out, b"attempts", event.attempts)?;
    put_map_bin(out, b"correlation_id", prefix.correlation_id)?;
    put_map_bin(out, b"created_at_ms", prefix.created_at())?;
    put_map_ref(
        out,
        b"error_ref",
        &prefix.ref_prefix,
        b'e',
        prefix.id,
        error_ver,
    )?;
    put_map_bin(out, b"event", event.kind.as_str().as_bytes())?;
    put_map_u64_text(out, b"fencing_token", event.fence)?;
    put_map_bin(out, b"id", prefix.id)?;
    if let Some((owner, deadline)) = &event.lease {
        put_map_u64_text(out, b"lease_deadline_ms", *deadline)?;
        put_map_bin(out, b"lease_owner", owner)?;
    } else {
        put_map_bin(out, b"lease_deadline_ms", b"")?;
        put_map_bin(out, b"lease_owner", b"")?;
    }
    match event.next_run_at {
        Some(next) => put_map_u64_text(out, b"next_run_at_ms", next)?,
        None => put_map_bin(out, b"next_run_at_ms", b"")?,
    }
    put_map_bin(out, b"parent_flow_id", prefix.parent_flow_id)?;
    put_map_ref(
        out,
        b"payload_ref",
        &prefix.ref_prefix,
        b'p',
        prefix.id,
        payload_ver,
    )?;
    put_map_u64_text(out, b"priority", u64::from(event.priority))?;
    put_map_ref(
        out,
        b"result_ref",
        &prefix.ref_prefix,
        b'r',
        prefix.id,
        result_ver,
    )?;
    put_map_bin(
        out,
        b"rewound_to_event_id",
        event
            .extras
            .get(6)
            .and_then(Option::as_deref)
            .unwrap_or(b""),
    )?;
    put_map_bin(out, b"root_flow_id", prefix.root_flow_id)?;
    put_map_bin(out, b"state", &event.state)?;
    put_map_bin(out, b"type", prefix.flow_type)?;
    put_map_bin(out, b"updated_at_ms", at_text)?;
    put_map_u64_text(out, b"version", event.version)?;

    for (name, json) in EXTRAS.iter().zip(&event.extras) {
        if let Some(json) = json {
            put_map_bin(out, name.as_bytes(), json)?;
        }
    }
    if let Some(retry) = &event.retry {
        put_retry_fields(out, retry)?;
    }
    for raw in hydrated.into_iter().flatten() {
        out.extend_from_slice(raw);
    }
    Some(())
}

/// Encodes `events` as an FSNP typed list of `[event_id, fields_map]` replies
/// directly into `out`. `hydrate` resolves optional pre-encoded `[payload,
/// result, error]` value pairs per event when `values: true`.
pub fn encode_history_into<F>(
    events: &[&HistoryEvent],
    record: &WorkflowRecord,
    partition: &Partition,
    meta: &FlowMeta,
    mut hydrate: F,
    out: &mut Vec<u8>,
) -> Option<()>
where
    F: FnMut([Option<u64>; 3], &mut [Option<EncodedValuePair>; 3]),
{
    let prefix = FlowPrefix::new(record, partition, meta);
    out.reserve(5_usize.saturating_add(events.len().saturating_mul(420)));
    out.push(5);
    put_u32(out, events.len())?;
    for event in events {
        let mut pairs: [Option<EncodedValuePair>; 3] = [None, None, None];
        hydrate(event.refs, &mut pairs);
        let [p0, p1, p2] = &pairs;
        let slices = [
            p0.as_ref().map(|p| p.bytes.as_slice()),
            p1.as_ref().map(|p| p.bytes.as_slice()),
            p2.as_ref().map(|p| p.bytes.as_slice()),
        ];
        encode_event_into(out, &prefix, event, slices)?;
    }
    Some(())
}
