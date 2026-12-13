//! Zero-`Term` fast-path typed-map decoders for hot Flow commands (Wave 10B):
//! reads standard FSNP typed-map frames directly without building intermediate
//! `Term::Map` / `Opts` trees, returning `None` on any uncommon, deadline, or
//! malformed input so callers fall back to the exact generic parser.

use std::collections::BTreeMap;

use wf_application::commands::flow::create::{
    CreateFlow, MAX_CORRELATION_ID_BYTES, MAX_PARTITION_KEY_BYTES, MAX_STATE_BYTES, MAX_TYPE_BYTES,
};
use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::flow::value_codec;
use wf_application::commands::flow::{FlowCommand, MAX_EXACT, MAX_FLOW_ID_BYTES, fork, schedule};

use crate::codec::Reader;

use super::typed_fast_get::fast_get;
use super::typed_fast_mutate::{MutateKind, fast_mutate, fast_value_put};
use super::typed_fast_orch::{fast_signal, fast_start_and_claim};
use super::typed_fast_query::fast_query;
use super::typed_fast_spawn::fast_spawn_children;
use super::typed_fast_steps::fast_run_steps_many;
use super::typed_flow::{fast_extend_lease, fast_step_continue};

const MAX_FAST_ENTRIES: usize = 16;

pub(super) fn read_opt_bin<'a>(reader: &mut Reader<'a>) -> Result<Option<&'a [u8]>, ()> {
    match reader.u8().ok_or(())? {
        0 => Ok(None),
        4 => Ok(Some(reader.bin().ok_or(())?)),
        _ => Err(()),
    }
}

pub(super) fn read_opt_u64(reader: &mut Reader<'_>) -> Result<Option<u64>, ()> {
    match reader.u8().ok_or(())? {
        0 => Ok(None),
        3 => Ok(Some(
            u64::try_from(reader.i64().ok_or(())?).map_err(|_| ())?,
        )),
        // The generic decoder holds integers as `i64` and refuses a frame
        // with a larger one, so the fast path leaves such a frame to it.
        8 => {
            let value = reader.u64().ok_or(())?;
            i64::try_from(value).map_err(|_| ())?;
            Ok(Some(value))
        }
        _ => Err(()),
    }
}

pub(super) fn read_opt_bool(reader: &mut Reader<'_>) -> Result<Option<bool>, ()> {
    match reader.u8().ok_or(())? {
        0 => Ok(None),
        1 => Ok(Some(true)),
        2 => Ok(Some(false)),
        _ => Err(()),
    }
}

#[derive(Default)]
struct CreateFields<'a> {
    id: Option<&'a [u8]>,
    flow_type: Option<&'a [u8]>,
    state: Option<&'a [u8]>,
    partition_key: Option<&'a [u8]>,
    payload: Option<&'a [u8]>,
    correlation_id: Option<&'a [u8]>,
    run_at_ms: Option<u64>,
    now_ms: Option<u64>,
    retention_ttl_ms: Option<u64>,
    priority: Option<u64>,
    idempotent: bool,
    seen: u16,
}

impl<'a> CreateFields<'a> {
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
            b"state" => {
                self.state = read_opt_bin(reader).ok()?;
                1 << 2
            }
            b"partition_key" => {
                self.partition_key = read_opt_bin(reader).ok()?;
                1 << 3
            }
            b"payload" => {
                self.payload = read_opt_bin(reader).ok()?;
                1 << 4
            }
            b"correlation_id" => {
                self.correlation_id = read_opt_bin(reader).ok()?;
                1 << 5
            }
            b"run_at_ms" => {
                self.run_at_ms = read_opt_u64(reader).ok()?;
                1 << 6
            }
            b"now_ms" => {
                self.now_ms = read_opt_u64(reader).ok()?;
                1 << 7
            }
            b"retention_ttl_ms" => {
                self.retention_ttl_ms = read_opt_u64(reader).ok()?;
                1 << 8
            }
            b"priority" => {
                self.priority = read_opt_u64(reader).ok()?;
                1 << 9
            }
            b"idempotent" => {
                self.idempotent = read_opt_bool(reader).ok()?.unwrap_or(false);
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

/// Decodes a standard typed-map `FLOW.CREATE` directly into a [`FlowCommand`]
/// without constructing `Term::Map` or `Opts`.
pub(crate) fn fast_create(body: &[u8], client_clock: bool) -> Option<FlowCommand> {
    let mut reader = Reader::new(body);
    if reader.u8()? != 6 {
        return None;
    }
    let count = reader.count(5)?;
    if count > MAX_FAST_ENTRIES {
        return None;
    }
    let mut fields = CreateFields::default();
    for _ in 0..count {
        fields.read_entry(&mut reader)?;
    }
    if !reader.is_empty() {
        return None;
    }
    let id = fields
        .id
        .filter(|bytes| !bytes.is_empty() && bytes.len() <= MAX_FLOW_ID_BYTES)?;
    let flow_type = fields
        .flow_type
        .filter(|bytes| !bytes.is_empty() && bytes.len() <= MAX_TYPE_BYTES)?;
    schedule::reject_reserved(id, flow_type).ok()?;
    let state = fields.state.unwrap_or(b"queued");
    if state.is_empty() || state.len() > MAX_STATE_BYTES || state == b"running" {
        return None;
    }
    if fields
        .partition_key
        .is_some_and(|key| key.is_empty() || key.len() > MAX_PARTITION_KEY_BYTES)
    {
        return None;
    }
    fork::reject_reserved(flow_type, fields.partition_key).ok()?;
    if fields
        .correlation_id
        .is_some_and(|cid| cid.len() > MAX_CORRELATION_ID_BYTES)
    {
        return None;
    }
    let priority = match fields.priority {
        None => 0_u8,
        Some(value) if value <= 2 => u8::try_from(value).ok()?,
        Some(_) => return None,
    };
    if fields.retention_ttl_ms == Some(0) {
        return None;
    }
    let now_ms = client_clock.then_some(fields.now_ms).flatten();
    if now_ms.is_some_and(|ms| ms > MAX_EXACT) || fields.run_at_ms.is_some_and(|ms| ms > MAX_EXACT)
    {
        return None;
    }
    let run_at_ms = fields.run_at_ms.or(now_ms);
    let payload = fields
        .payload
        .map(|bytes| value_codec::escape(bytes.to_vec()));
    Some(FlowCommand::Create(Box::new(CreateFlow {
        id: id.to_vec(),
        flow_type: flow_type.to_vec(),
        state: state.to_vec(),
        partition_key: fields.partition_key.map(<[u8]>::to_vec),
        payload,
        parent_flow_id: None,
        root_flow_id: None,
        correlation_id: fields.correlation_id.map(<[u8]>::to_vec),
        idempotent: fields.idempotent,
        now_ms,
        run_at_ms,
        priority,
        retention_ttl_ms: fields.retention_ttl_ms,
        max_active_ms: None,
        history_hot_max_events: None,
        history_max_events: None,
        attributes: Attributes::new(),
        state_meta: BTreeMap::new(),
        values: BTreeMap::new(),
        value_refs: BTreeMap::new(),
        payload_ref: None,
    })))
}

/// Dispatches any typed-map Flow command that has a zero-`Term` fast decoder.
pub(crate) fn fast_flow_command(
    name: &str,
    body: &[u8],
    client_clock: bool,
) -> Option<FlowCommand> {
    match name {
        "FLOW.CREATE" => fast_create(body, client_clock),
        "FLOW.GET" => fast_get(body),
        "FLOW.QUERY" => fast_query(body),
        "FLOW.COMPLETE" => fast_mutate(MutateKind::Complete, body, client_clock),
        "FLOW.TRANSITION" => fast_mutate(MutateKind::Transition, body, client_clock),
        "FLOW.RETRY" => fast_mutate(MutateKind::Retry, body, client_clock),
        "FLOW.FAIL" => fast_mutate(MutateKind::Fail, body, client_clock),
        "FLOW.CANCEL" => fast_mutate(MutateKind::Cancel, body, client_clock),
        "FLOW.VALUE.PUT" => fast_value_put(body, client_clock),
        "FLOW.EXTEND_LEASE" => fast_extend_lease(body, client_clock),
        "FLOW.STEP_CONTINUE" => fast_step_continue(body, client_clock),
        "FLOW.SIGNAL" => fast_signal(body, client_clock),
        "FLOW.START_AND_CLAIM" => fast_start_and_claim(body, client_clock),
        "FLOW.RUN_STEPS_MANY" => fast_run_steps_many(body, client_clock),
        "FLOW.SPAWN_CHILDREN" => fast_spawn_children(body, client_clock),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use wf_application::commands::flow;

    use crate::codec::Value;
    use crate::request;

    use super::fast_create;

    fn encode_map(entries: Vec<(&str, Value)>) -> Result<Vec<u8>, String> {
        let map = Value::Map(
            entries
                .into_iter()
                .map(|(k, v)| (k.as_bytes().to_vec(), v))
                .collect(),
        );
        let mut out = Vec::new();
        map.encode(&mut out)
            .map_err(|_| "encode failed".to_owned())?;
        Ok(out)
    }

    #[test]
    fn fast_create_matches_generic_flow_parse() -> Result<(), String> {
        for payload in [b"{\"ok\":true}".as_slice(), &[0xF7, b'F', b'T', 1, 2]] {
            let body = encode_map(vec![
                ("id", Value::Bin(b"f1".to_vec())),
                ("type", Value::Bin(b"jobs".to_vec())),
                ("state", Value::Bin(b"queued".to_vec())),
                ("partition_key", Value::Bin(b"p1".to_vec())),
                ("payload", Value::Bin(payload.to_vec())),
                ("priority", Value::Int(2)),
                ("idempotent", Value::Bool(true)),
                ("run_at_ms", Value::Int(12345)),
                ("correlation_id", Value::Bin(b"corr-1".to_vec())),
                ("retention_ttl_ms", Value::Int(60_000)),
            ])?;
            let fast = fast_create(&body, false).ok_or("expected fast create")?;
            let args = request::options("FLOW.CREATE", &body).map_err(|e| e.to_string())?;
            let generic = flow::parse("FLOW.CREATE", &args).map_err(|e| e.to_string())?;
            assert_eq!(fast, generic);
        }

        // Non-binary payload, deadline_ms, or reserved id fall back cleanly.
        let non_bin = encode_map(vec![
            ("id", Value::Bin(b"f1".to_vec())),
            ("type", Value::Bin(b"jobs".to_vec())),
            ("payload", Value::Int(42)),
        ])?;
        assert!(fast_create(&non_bin, false).is_none());

        let with_deadline = encode_map(vec![
            ("id", Value::Bin(b"f1".to_vec())),
            ("type", Value::Bin(b"jobs".to_vec())),
            ("deadline_ms", Value::Int(999)),
        ])?;
        assert!(fast_create(&with_deadline, false).is_none());

        let reserved = encode_map(vec![
            ("id", Value::Bin(b"__ferricstore_schedule__:1".to_vec())),
            ("type", Value::Bin(b"jobs".to_vec())),
        ])?;
        assert!(fast_create(&reserved, false).is_none());
        Ok(())
    }
}
