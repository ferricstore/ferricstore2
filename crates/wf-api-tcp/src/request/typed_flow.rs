//! Zero-`Term` fast-path typed-map decoders for `FLOW.EXTEND_LEASE` and
//! `FLOW.STEP_CONTINUE`: reads the FSNP typed map directly without allocating
//! intermediate `Term::Map` entries or an `Opts` hash map, falling back to
//! `generic::flow` on any metadata, deadline, or edge-case field.

use std::collections::BTreeMap;

use wf_application::commands::flow::FlowCommand;
use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::flow::mutate::{Change, Mutation};

use crate::codec::Reader;

const DEFAULT_LEASE_MS: u64 = 30_000;
const MAX_FAST_ENTRIES: usize = 16;

fn read_opt_bin<'a>(reader: &mut Reader<'a>) -> Result<Option<&'a [u8]>, ()> {
    match reader.u8().ok_or(())? {
        0 => Ok(None),
        4 => Ok(Some(reader.bin().ok_or(())?)),
        _ => Err(()),
    }
}

fn read_opt_u64(reader: &mut Reader<'_>) -> Result<Option<u64>, ()> {
    match reader.u8().ok_or(())? {
        0 => Ok(None),
        3 => Ok(Some(
            u64::try_from(reader.i64().ok_or(())?).map_err(|_| ())?,
        )),
        8 => Ok(Some(reader.u64().ok_or(())?)),
        _ => Err(()),
    }
}

fn build_mutation(
    id: &[u8],
    partition_key: Option<&[u8]>,
    now_ms: Option<u64>,
    fence: u64,
    lease_token: &[u8],
    change: Change,
) -> FlowCommand {
    FlowCommand::Mutate(Box::new(Mutation {
        id: id.to_vec(),
        partition_key: partition_key.map(<[u8]>::to_vec),
        now_ms,
        fence,
        lease_token: Some(lease_token.to_vec()),
        attributes_merge: Attributes::new(),
        attributes_delete: Vec::new(),
        state_meta: BTreeMap::new(),
        values: BTreeMap::new(),
        value_refs: BTreeMap::new(),
        drop_values: Vec::new(),
        override_values: Vec::new(),
        payload_ref: None,
        change,
    }))
}

/// Decodes a standard typed-map `FLOW.EXTEND_LEASE` directly into a
/// [`FlowCommand`] without constructing `Term::Map` or `Opts`. Returns `None`
/// for any uncommon/malformed input so the caller falls back to the generic path.
pub(crate) fn fast_extend_lease(body: &[u8], client_clock: bool) -> Option<FlowCommand> {
    let mut reader = Reader::new(body);
    if reader.u8()? != 6 {
        return None;
    }
    let count = reader.count(5)?;
    if count > MAX_FAST_ENTRIES {
        return None;
    }
    let mut id: Option<&[u8]> = None;
    let mut partition_key: Option<&[u8]> = None;
    let mut lease_token: Option<&[u8]> = None;
    let mut fence: Option<u64> = None;
    let mut lease_ms: Option<u64> = None;
    let mut now_ms: Option<u64> = None;
    let mut ok_on_success = false;
    let mut seen: u8 = 0;

    for _ in 0..count {
        let key = reader.bin()?;
        let bit: u8 = match key {
            b"id" => {
                id = read_opt_bin(&mut reader).ok()?;
                1 << 0
            }
            b"partition_key" => {
                partition_key = read_opt_bin(&mut reader).ok()?;
                1 << 1
            }
            b"lease_token" => {
                lease_token = read_opt_bin(&mut reader).ok()?;
                1 << 2
            }
            b"fencing_token" => {
                fence = read_opt_u64(&mut reader).ok()?;
                1 << 3
            }
            b"lease_ms" => {
                lease_ms = read_opt_u64(&mut reader).ok()?;
                1 << 4
            }
            b"now_ms" => {
                now_ms = read_opt_u64(&mut reader).ok()?;
                1 << 5
            }
            b"return" => {
                match read_opt_bin(&mut reader).ok()? {
                    None | Some(b"record") => ok_on_success = false,
                    Some(b"ok_on_success") => ok_on_success = true,
                    Some(_) => return None,
                }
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
    let lease_token = lease_token.filter(|bytes| !bytes.is_empty())?;
    if partition_key.is_some_and(<[u8]>::is_empty) {
        return None;
    }
    let fence = fence?;
    let lease_ms = lease_ms.unwrap_or(DEFAULT_LEASE_MS);
    if lease_ms == 0 {
        return None;
    }
    Some(build_mutation(
        id,
        partition_key,
        client_clock.then_some(now_ms).flatten(),
        fence,
        lease_token,
        Change::ExtendLease {
            lease_ms,
            ok_on_success,
            renewed: false,
        },
    ))
}

#[derive(Default)]
struct StepFields<'a> {
    id: Option<&'a [u8]>,
    partition_key: Option<&'a [u8]>,
    lease_token: Option<&'a [u8]>,
    from_state: Option<&'a [u8]>,
    to_state: Option<&'a [u8]>,
    worker: Option<&'a [u8]>,
    fence: Option<u64>,
    lease_ms: Option<u64>,
    now_ms: Option<u64>,
    compact: bool,
    seen: u16,
}

impl<'a> StepFields<'a> {
    fn read_entry(&mut self, reader: &mut Reader<'a>) -> Option<()> {
        let bit: u16 = match reader.bin()? {
            b"id" => {
                self.id = read_opt_bin(reader).ok()?;
                1 << 0
            }
            b"partition_key" => {
                self.partition_key = read_opt_bin(reader).ok()?;
                1 << 1
            }
            b"lease_token" => {
                self.lease_token = read_opt_bin(reader).ok()?;
                1 << 2
            }
            b"fencing_token" => {
                self.fence = read_opt_u64(reader).ok()?;
                1 << 3
            }
            b"from_state" => {
                self.from_state = read_opt_bin(reader).ok()?;
                1 << 4
            }
            b"to_state" => {
                self.to_state = read_opt_bin(reader).ok()?;
                1 << 5
            }
            b"lease_ms" => {
                self.lease_ms = read_opt_u64(reader).ok()?;
                1 << 6
            }
            b"worker" => {
                self.worker = read_opt_bin(reader).ok()?;
                1 << 7
            }
            b"now_ms" => {
                self.now_ms = read_opt_u64(reader).ok()?;
                1 << 8
            }
            b"return" => {
                match read_opt_bin(reader).ok()? {
                    None | Some(b"record") => self.compact = false,
                    Some(b"jobs_compact") => self.compact = true,
                    Some(_) => return None,
                }
                1 << 9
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

/// Decodes a standard typed-map `FLOW.STEP_CONTINUE` directly into a
/// [`FlowCommand`] without constructing `Term::Map` or `Opts`. Returns `None`
/// for any uncommon/malformed input so the caller falls back to the generic path.
pub(crate) fn fast_step_continue(body: &[u8], client_clock: bool) -> Option<FlowCommand> {
    let mut reader = Reader::new(body);
    if reader.u8()? != 6 {
        return None;
    }
    let count = reader.count(5)?;
    if count > MAX_FAST_ENTRIES {
        return None;
    }
    let mut fields = StepFields::default();
    for _ in 0..count {
        fields.read_entry(&mut reader)?;
    }
    if !reader.is_empty() {
        return None;
    }
    let id = fields.id.filter(|bytes| !bytes.is_empty())?;
    let lease_token = fields.lease_token.filter(|bytes| !bytes.is_empty())?;
    let from = fields.from_state.filter(|bytes| !bytes.is_empty())?;
    let to = fields
        .to_state
        .filter(|bytes| !bytes.is_empty() && *bytes != b"running" && bytes.len() <= 64)?;
    if fields.partition_key.is_some_and(<[u8]>::is_empty)
        || fields.worker.is_some_and(<[u8]>::is_empty)
    {
        return None;
    }
    let fence = fields.fence?;
    let lease_ms = fields.lease_ms.unwrap_or(DEFAULT_LEASE_MS);
    if lease_ms == 0 {
        return None;
    }
    Some(build_mutation(
        id,
        fields.partition_key,
        client_clock.then_some(fields.now_ms).flatten(),
        fence,
        lease_token,
        Change::StepContinue {
            from: from.to_vec(),
            to: to.to_vec(),
            lease_ms,
            worker: fields.worker.map(<[u8]>::to_vec),
            payload: None,
            compact: fields.compact,
        },
    ))
}

#[cfg(test)]
mod tests {
    use wf_application::commands::flow;

    use crate::codec::Value;
    use crate::request;

    use super::{fast_extend_lease, fast_step_continue};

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
    fn fast_extend_lease_matches_generic_flow_parse() -> Result<(), String> {
        let body = encode_map(vec![
            ("id", Value::Bin(b"f1".to_vec())),
            ("partition_key", Value::Bin(b"p1".to_vec())),
            ("lease_token", Value::Bin(b"tok".to_vec())),
            ("fencing_token", Value::Int(3)),
            ("lease_ms", Value::Int(45_000)),
            ("return", Value::Bin(b"ok_on_success".to_vec())),
        ])?;
        let fast = fast_extend_lease(&body, false).ok_or("expected fast extend_lease")?;
        let args = request::options("FLOW.EXTEND_LEASE", &body).map_err(|e| e.to_string())?;
        let generic = flow::parse("FLOW.EXTEND_LEASE", &args).map_err(|e| e.to_string())?;
        assert_eq!(fast, generic);

        // Unknown / deadline_ms / meta fields fall back cleanly.
        let with_deadline = encode_map(vec![
            ("id", Value::Bin(b"f1".to_vec())),
            ("lease_token", Value::Bin(b"tok".to_vec())),
            ("fencing_token", Value::Int(1)),
            ("deadline_ms", Value::Int(999)),
        ])?;
        assert!(fast_extend_lease(&with_deadline, false).is_none());
        Ok(())
    }

    #[test]
    fn fast_step_continue_matches_generic_flow_parse() -> Result<(), String> {
        let body = encode_map(vec![
            ("id", Value::Bin(b"f2".to_vec())),
            ("partition_key", Value::Bin(b"p1".to_vec())),
            ("lease_token", Value::Bin(b"tok".to_vec())),
            ("fencing_token", Value::Int(2)),
            ("from_state", Value::Bin(b"s1".to_vec())),
            ("to_state", Value::Bin(b"s2".to_vec())),
            ("lease_ms", Value::Int(60_000)),
            ("worker", Value::Bin(b"w1".to_vec())),
            ("return", Value::Bin(b"jobs_compact".to_vec())),
        ])?;
        let fast = fast_step_continue(&body, false).ok_or("expected fast step_continue")?;
        let args = request::options("FLOW.STEP_CONTINUE", &body).map_err(|e| e.to_string())?;
        let generic = flow::parse("FLOW.STEP_CONTINUE", &args).map_err(|e| e.to_string())?;
        assert_eq!(fast, generic);

        // Payload update falls back cleanly.
        let with_payload = encode_map(vec![
            ("id", Value::Bin(b"f2".to_vec())),
            ("lease_token", Value::Bin(b"tok".to_vec())),
            ("fencing_token", Value::Int(2)),
            ("from_state", Value::Bin(b"s1".to_vec())),
            ("to_state", Value::Bin(b"s2".to_vec())),
            ("payload", Value::Bin(b"new".to_vec())),
        ])?;
        assert!(fast_step_continue(&with_payload, false).is_none());

        // Over-long to_state (> 64 bytes) falls back cleanly.
        let long_to = encode_map(vec![
            ("id", Value::Bin(b"f2".to_vec())),
            ("lease_token", Value::Bin(b"tok".to_vec())),
            ("fencing_token", Value::Int(2)),
            ("from_state", Value::Bin(b"s1".to_vec())),
            ("to_state", Value::Bin(vec![b'x'; 65])),
        ])?;
        assert!(fast_step_continue(&long_to, false).is_none());
        Ok(())
    }
}
