//! Zero-`Term` fast-path typed-map decoders for `FLOW.SIGNAL` and
//! `FLOW.START_AND_CLAIM` (Wave 10B).

use std::collections::BTreeMap;

use wf_application::commands::flow::create::{
    CreateFlow, MAX_CORRELATION_ID_BYTES, MAX_PARTITION_KEY_BYTES, MAX_STATE_BYTES, MAX_TYPE_BYTES,
};
use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::flow::signal::Signal;
use wf_application::commands::flow::start::StartAndClaim;
use wf_application::commands::flow::{
    FlowCommand, MAX_EXACT, MAX_FLOW_ID_BYTES, fork, schedule, value_codec,
};

use crate::codec::Reader;

use super::typed_fast::{read_opt_bin, read_opt_u64};

const MAX_FAST_ENTRIES: usize = 16;
const DEFAULT_LEASE_MS: u64 = 30_000;

fn read_if_states(reader: &mut Reader<'_>) -> Option<Vec<Vec<u8>>> {
    match reader.u8()? {
        0 => Some(Vec::new()),
        4 => {
            let state = reader.bin()?;
            (!state.is_empty()).then(|| vec![state.to_vec()])
        }
        5 => {
            let count = reader.count(5)?;
            let mut out = Vec::with_capacity(count);
            for _ in 0..count {
                if reader.u8()? != 4 {
                    return None;
                }
                let state = reader.bin()?;
                if state.is_empty() {
                    return None;
                }
                out.push(state.to_vec());
            }
            Some(out)
        }
        _ => None,
    }
}

/// Decodes a plain typed-map `FLOW.SIGNAL` directly into a [`FlowCommand`].
pub(super) fn fast_signal(body: &[u8], client_clock: bool) -> Option<FlowCommand> {
    let mut reader = Reader::new(body);
    if reader.u8()? != 6 {
        return None;
    }
    let count = reader.count(5)?;
    if count > MAX_FAST_ENTRIES {
        return None;
    }
    let mut id: Option<&[u8]> = None;
    let mut signal: Option<&[u8]> = None;
    let mut partition_key: Option<&[u8]> = None;
    let mut if_state: Vec<Vec<u8>> = Vec::new();
    let mut transition_to: Option<&[u8]> = None;
    let mut now_ms: Option<u64> = None;
    let mut run_at_ms: Option<u64> = None;
    let mut seen: u8 = 0;

    for _ in 0..count {
        let bit: u8 = match reader.bin()? {
            b"id" => {
                id = read_opt_bin(&mut reader).ok()?;
                1 << 0
            }
            b"signal" => {
                signal = read_opt_bin(&mut reader).ok()?;
                1 << 1
            }
            b"partition_key" => {
                partition_key = read_opt_bin(&mut reader).ok()?;
                1 << 2
            }
            b"if_state" => {
                if_state = read_if_states(&mut reader)?;
                1 << 3
            }
            b"transition_to" => {
                transition_to = read_opt_bin(&mut reader).ok()?;
                1 << 4
            }
            b"now_ms" => {
                now_ms = read_opt_u64(&mut reader).ok()?;
                1 << 5
            }
            b"run_at_ms" => {
                run_at_ms = read_opt_u64(&mut reader).ok()?;
                1 << 6
            }
            _ => return None,
        };
        if seen & bit != 0 {
            return None;
        }
        seen |= bit;
    }
    if !reader.is_empty() {
        return None;
    }
    let id = id.filter(|bytes| !bytes.is_empty())?;
    let signal = signal.filter(|bytes| !bytes.is_empty())?;
    if partition_key.is_some_and(<[u8]>::is_empty) {
        return None;
    }
    if transition_to.is_some_and(|state| state.is_empty() || state == b"running") {
        return None;
    }
    let now_ms = client_clock.then_some(now_ms).flatten();
    if now_ms.is_some_and(|ms| ms > MAX_EXACT) || run_at_ms.is_some_and(|ms| ms > MAX_EXACT) {
        return None;
    }
    Some(FlowCommand::Signal(Box::new(Signal {
        id: id.to_vec(),
        partition_key: partition_key.map(<[u8]>::to_vec),
        signal: signal.to_vec(),
        if_state,
        transition_to: transition_to.map(<[u8]>::to_vec),
        idempotency_key: None,
        now_ms,
        run_at_ms,
        values: BTreeMap::new(),
        value_refs: BTreeMap::new(),
        drop_values: Vec::new(),
        override_values: Vec::new(),
    })))
}

#[derive(Default)]
struct StartFields<'a> {
    id: Option<&'a [u8]>,
    flow_type: Option<&'a [u8]>,
    initial_state: Option<&'a [u8]>,
    worker: Option<&'a [u8]>,
    lease_ms: Option<u64>,
    now_ms: Option<u64>,
    partition_key: Option<&'a [u8]>,
    payload: Option<&'a [u8]>,
    correlation_id: Option<&'a [u8]>,
    priority: Option<u64>,
    retention_ttl_ms: Option<u64>,
    seen: u16,
}

impl<'a> StartFields<'a> {
    fn read_entry(&mut self, reader: &mut Reader<'a>) -> Option<()> {
        let bit: u16 = match reader.bin()? {
            b"id" => {
                self.id = read_opt_bin(reader).ok()?;
                1 << 0
            }
            b"type" => {
                self.flow_type = read_opt_bin(reader).ok()?;
                1 << 1
            }
            b"initial_state" => {
                self.initial_state = read_opt_bin(reader).ok()?;
                1 << 2
            }
            b"worker" => {
                self.worker = read_opt_bin(reader).ok()?;
                1 << 3
            }
            b"lease_ms" => {
                self.lease_ms = read_opt_u64(reader).ok()?;
                1 << 4
            }
            b"now_ms" => {
                self.now_ms = read_opt_u64(reader).ok()?;
                1 << 5
            }
            b"partition_key" => {
                self.partition_key = read_opt_bin(reader).ok()?;
                1 << 6
            }
            b"payload" => {
                self.payload = read_opt_bin(reader).ok()?;
                1 << 7
            }
            b"correlation_id" => {
                self.correlation_id = read_opt_bin(reader).ok()?;
                1 << 8
            }
            b"priority" => {
                self.priority = read_opt_u64(reader).ok()?;
                1 << 9
            }
            b"retention_ttl_ms" => {
                self.retention_ttl_ms = read_opt_u64(reader).ok()?;
                1 << 10
            }
            _ => return None,
        };
        if self.seen & bit != 0 {
            return None;
        }
        self.seen |= bit;
        Some(())
    }
}

/// Decodes a standard typed-map `FLOW.START_AND_CLAIM` directly into a
/// [`FlowCommand`].
pub(super) fn fast_start_and_claim(body: &[u8], client_clock: bool) -> Option<FlowCommand> {
    let mut reader = Reader::new(body);
    if reader.u8()? != 6 {
        return None;
    }
    let count = reader.count(5)?;
    if count > MAX_FAST_ENTRIES {
        return None;
    }
    let mut f = StartFields::default();
    for _ in 0..count {
        f.read_entry(&mut reader)?;
    }
    if !reader.is_empty() {
        return None;
    }
    let id =
        f.id.filter(|bytes| !bytes.is_empty() && bytes.len() <= MAX_FLOW_ID_BYTES)?;
    let flow_type = f
        .flow_type
        .filter(|bytes| !bytes.is_empty() && bytes.len() <= MAX_TYPE_BYTES)?;
    schedule::reject_reserved(id, flow_type).ok()?;
    let state = f.initial_state.filter(|bytes| {
        !bytes.is_empty() && bytes.len() <= MAX_STATE_BYTES && *bytes != b"running"
    })?;
    let worker = f
        .worker
        .filter(|bytes| !bytes.is_empty() && bytes.len() <= 256)?;
    let lease_ms = f.lease_ms.unwrap_or(DEFAULT_LEASE_MS);
    if lease_ms == 0 || lease_ms > MAX_EXACT {
        return None;
    }
    if f.partition_key
        .is_some_and(|key| key.is_empty() || key.len() > MAX_PARTITION_KEY_BYTES)
    {
        return None;
    }
    fork::reject_reserved(flow_type, f.partition_key).ok()?;
    if f.correlation_id
        .is_some_and(|cid| cid.len() > MAX_CORRELATION_ID_BYTES)
    {
        return None;
    }
    let priority = match f.priority {
        None => 0_u8,
        Some(value) if value <= 2 => u8::try_from(value).ok()?,
        Some(_) => return None,
    };
    if f.retention_ttl_ms == Some(0) {
        return None;
    }
    let now_ms = client_clock.then_some(f.now_ms).flatten();
    if now_ms.is_some_and(|ms| ms > MAX_EXACT) {
        return None;
    }
    let payload = f.payload.map(|bytes| value_codec::escape(bytes.to_vec()));
    Some(FlowCommand::StartAndClaim(Box::new(StartAndClaim {
        create: CreateFlow {
            id: id.to_vec(),
            flow_type: flow_type.to_vec(),
            state: state.to_vec(),
            partition_key: f.partition_key.map(<[u8]>::to_vec),
            payload,
            parent_flow_id: None,
            root_flow_id: None,
            correlation_id: f.correlation_id.map(<[u8]>::to_vec),
            idempotent: false,
            now_ms,
            run_at_ms: now_ms,
            priority,
            retention_ttl_ms: f.retention_ttl_ms,
            max_active_ms: None,
            history_hot_max_events: None,
            history_max_events: None,
            attributes: Attributes::new(),
            state_meta: BTreeMap::new(),
            values: BTreeMap::new(),
            value_refs: BTreeMap::new(),
            payload_ref: None,
        },
        worker: worker.to_vec(),
        lease_ms,
    })))
}

#[cfg(test)]
mod tests;
