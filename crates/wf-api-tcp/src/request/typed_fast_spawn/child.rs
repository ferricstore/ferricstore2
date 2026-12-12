//! Child item decoding and [`CreateFlow`] construction for
//! [`super::fast_spawn_children`].

use std::collections::BTreeMap;

use wf_application::commands::flow::create::{
    CreateFlow, MAX_CORRELATION_ID_BYTES, MAX_PARTITION_KEY_BYTES, MAX_STATE_BYTES, MAX_TYPE_BYTES,
};
use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::flow::{MAX_EXACT, MAX_FLOW_ID_BYTES, fork, schedule, value_codec};

use crate::codec::Reader;

use super::super::typed_fast::{read_opt_bin, read_opt_bool, read_opt_u64};

const MAX_CHILDREN: usize = 100_000;

#[derive(Clone, Copy)]
pub(super) struct RawChild<'a> {
    pub(super) id: &'a [u8],
    flow_type: Option<&'a [u8]>,
    state: Option<&'a [u8]>,
    partition_key: Option<&'a [u8]>,
    payload: Option<&'a [u8]>,
    correlation_id: Option<&'a [u8]>,
    run_at_ms: Option<u64>,
    priority: Option<u64>,
    idempotent: Option<bool>,
    retention_ttl_ms: Option<u64>,
}

#[derive(Clone, Copy, Default)]
pub(super) struct ChildDefaults<'a> {
    pub(super) flow_type: Option<&'a [u8]>,
    pub(super) state: Option<&'a [u8]>,
    pub(super) payload: Option<&'a [u8]>,
    pub(super) correlation_id: Option<&'a [u8]>,
    pub(super) run_at_ms: Option<u64>,
    pub(super) priority: Option<u64>,
    pub(super) idempotent: Option<bool>,
    pub(super) retention_ttl_ms: Option<u64>,
}

fn read_child<'a>(reader: &mut Reader<'a>) -> Option<RawChild<'a>> {
    if reader.u8()? != 6 {
        return None;
    }
    let count = reader.count(5)?;
    if count > 12 {
        return None;
    }
    let mut id: Option<&'a [u8]> = None;
    let mut flow_type: Option<&'a [u8]> = None;
    let mut state: Option<&'a [u8]> = None;
    let mut partition_key: Option<&'a [u8]> = None;
    let mut payload: Option<&'a [u8]> = None;
    let mut correlation_id: Option<&'a [u8]> = None;
    let mut run_at_ms: Option<u64> = None;
    let mut priority: Option<u64> = None;
    let mut idempotent: Option<bool> = None;
    let mut retention_ttl_ms: Option<u64> = None;
    let mut seen: u16 = 0;

    for _ in 0..count {
        let bit: u16 = match reader.bin()? {
            b"id" => {
                id = read_opt_bin(reader).ok()?;
                1 << 0
            }
            b"type" => {
                flow_type = read_opt_bin(reader).ok()?;
                1 << 1
            }
            b"state" => {
                state = read_opt_bin(reader).ok()?;
                1 << 2
            }
            b"partition_key" => {
                partition_key = read_opt_bin(reader).ok()?;
                1 << 3
            }
            b"payload" => {
                payload = read_opt_bin(reader).ok()?;
                1 << 4
            }
            b"correlation_id" => {
                correlation_id = read_opt_bin(reader).ok()?;
                1 << 5
            }
            b"run_at_ms" => {
                run_at_ms = read_opt_u64(reader).ok()?;
                1 << 6
            }
            b"priority" => {
                priority = read_opt_u64(reader).ok()?;
                1 << 7
            }
            b"idempotent" => {
                idempotent = read_opt_bool(reader).ok()?;
                1 << 8
            }
            b"retention_ttl_ms" => {
                retention_ttl_ms = read_opt_u64(reader).ok()?;
                1 << 9
            }
            _ => return None,
        };
        if seen & bit != 0 {
            return None;
        }
        seen |= bit;
    }
    let id = id.filter(|bytes| !bytes.is_empty() && bytes.len() <= MAX_FLOW_ID_BYTES)?;
    Some(RawChild {
        id,
        flow_type,
        state,
        partition_key,
        payload,
        correlation_id,
        run_at_ms,
        priority,
        idempotent,
        retention_ttl_ms,
    })
}

pub(super) fn read_children<'a>(reader: &mut Reader<'a>) -> Option<Vec<RawChild<'a>>> {
    if reader.u8()? != 5 {
        return None;
    }
    let count = reader.count(5)?;
    if count == 0 || count > MAX_CHILDREN {
        return None;
    }
    let mut children = Vec::with_capacity(count);
    for _ in 0..count {
        children.push(read_child(reader)?);
    }
    Some(children)
}

pub(super) fn build_child(
    raw: RawChild<'_>,
    defaults: ChildDefaults<'_>,
    parent_partition: &[u8],
    now_ms: Option<u64>,
) -> Option<CreateFlow> {
    let flow_type = raw
        .flow_type
        .or(defaults.flow_type)
        .filter(|b| !b.is_empty() && b.len() <= MAX_TYPE_BYTES)?;
    schedule::reject_reserved(raw.id, flow_type).ok()?;
    let state = raw.state.or(defaults.state).unwrap_or(b"queued");
    if state.is_empty() || state.len() > MAX_STATE_BYTES || state == b"running" {
        return None;
    }
    let inherited = raw.partition_key.is_none();
    if let Some(key) = raw.partition_key {
        if key.is_empty() || key.len() > MAX_PARTITION_KEY_BYTES {
            return None;
        }
        fork::reject_reserved(flow_type, Some(key)).ok()?;
    } else {
        fork::reject_reserved(flow_type, None).ok()?;
    }
    let correlation_id = raw.correlation_id.or(defaults.correlation_id);
    if correlation_id.is_some_and(|cid| cid.len() > MAX_CORRELATION_ID_BYTES) {
        return None;
    }
    let priority = match raw.priority.or(defaults.priority) {
        None => 0_u8,
        Some(v) if v <= 2 => u8::try_from(v).ok()?,
        Some(_) => return None,
    };
    let retention_ttl_ms = raw.retention_ttl_ms.or(defaults.retention_ttl_ms);
    if retention_ttl_ms == Some(0) {
        return None;
    }
    let run_at_ms = raw.run_at_ms.or(defaults.run_at_ms).or(now_ms);
    if run_at_ms.is_some_and(|ms| ms > MAX_EXACT) {
        return None;
    }
    let payload = raw
        .payload
        .or(defaults.payload)
        .map(|b| value_codec::escape(b.to_vec()));
    let partition_key = if inherited {
        Some(parent_partition.to_vec())
    } else {
        raw.partition_key.map(<[u8]>::to_vec)
    };
    Some(CreateFlow {
        id: raw.id.to_vec(),
        flow_type: flow_type.to_vec(),
        state: state.to_vec(),
        partition_key,
        payload,
        parent_flow_id: None,
        root_flow_id: None,
        correlation_id: correlation_id.map(<[u8]>::to_vec),
        idempotent: raw.idempotent.or(defaults.idempotent).unwrap_or(false),
        now_ms,
        run_at_ms,
        priority,
        retention_ttl_ms,
        max_active_ms: None,
        history_hot_max_events: None,
        history_max_events: None,
        attributes: Attributes::new(),
        state_meta: BTreeMap::new(),
        values: BTreeMap::new(),
        value_refs: BTreeMap::new(),
        payload_ref: None,
    })
}
