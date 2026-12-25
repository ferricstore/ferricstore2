//! Zero-`Term` fast-path typed-map decoder for `FLOW.CLAIM_DUE` and
//! `FLOW.RECLAIM`: decodes standard typed-map claim requests straight into
//! [`ParsedClaim`] without constructing intermediate `Term::Map` / `Opts`
//! trees, returning `None` on fork, governance, payload/values overrides,
//! deadlines, or malformed inputs so callers fall back to `claim::parse`.

use wf_application::commands::flow::claim::{
    ClaimReturn, MAX_RAW_PREFER_PARTITIONS, ParsedClaim, preference, scope,
};
use wf_application::commands::flow::record::{DEFAULT_PAYLOAD_MAX_BYTES, Include, Values};
use wf_application::commands::flow::{MAX_EXACT, schedule};
use wf_application::commands::queue::{ClaimFlows, ClaimGovernance, Preference};

use crate::codec::Reader;

use super::typed_fast::read_opt_bin;
use super::typed_fast_mutate::{
    read_bool_strict, read_now_ms, read_opt_priority, read_pos_u64_exact, read_u64_exact,
};

#[cfg(test)]
mod tests;

const MAX_FAST_ENTRIES: usize = 16;
const MAX_FOOTPRINT: usize = 64;
const DEFAULT_LEASE_MS: u64 = 30_000;
const MAX_WORKER_BYTES: usize = 256;
const MAX_CLAIM_LIMIT: u64 = 10_000;
const MAX_BLOCK_MS: u64 = 0xFFFF_FFFF;

const BIT_STATE: u16 = 1 << 1;
const BIT_STATES: u16 = 1 << 2;
const BIT_PARTITION_KEY: u16 = 1 << 12;
const BIT_PARTITION_KEYS: u16 = 1 << 13;

fn read_shape(text: &[u8]) -> Option<ClaimReturn> {
    let cases: &[(&[u8], ClaimReturn)] = &[
        (b"records", ClaimReturn::Records),
        (b"record", ClaimReturn::Records),
        (b"full", ClaimReturn::Records),
        (b"jobs", ClaimReturn::Jobs),
        (b"job", ClaimReturn::Jobs),
        (b"jobs_compact", ClaimReturn::JobsCompact),
        (b"jobs_compact_attrs", ClaimReturn::JobsCompactAttrs),
        (b"jobs_compact_state", ClaimReturn::JobsCompactState),
        (
            b"jobs_compact_state_attrs",
            ClaimReturn::JobsCompactStateAttrs,
        ),
    ];
    cases
        .iter()
        .find(|(name, _)| text.eq_ignore_ascii_case(name))
        .map(|(_, shape)| *shape)
}

fn read_states_value(reader: &mut Reader<'_>) -> Option<Vec<Vec<u8>>> {
    match reader.u8()? {
        4 => {
            let name = reader.bin()?;
            if name.eq_ignore_ascii_case(b"any") {
                Some(Vec::new())
            } else if name.is_empty() {
                None
            } else {
                Some(vec![name.to_vec()])
            }
        }
        5 => {
            let count = reader.count(5)?;
            if count > MAX_FOOTPRINT {
                return None;
            }
            let mut out = Vec::with_capacity(count);
            let mut any_seen = false;
            for _ in 0..count {
                if reader.u8()? != 4 {
                    return None;
                }
                let name = reader.bin()?;
                if name.eq_ignore_ascii_case(b"any") {
                    any_seen = true;
                    continue;
                }
                if name.is_empty() {
                    return None;
                }
                if !out.iter().any(|existing: &Vec<u8>| existing == name) {
                    out.push(name.to_vec());
                }
            }
            if any_seen && !out.is_empty() {
                return None;
            }
            Some(out)
        }
        _ => None,
    }
}

fn read_partition_keys(reader: &mut Reader<'_>) -> Option<Vec<Vec<u8>>> {
    if reader.u8()? != 5 {
        return None;
    }
    let count = reader.count(5)?;
    if count == 0 || count > MAX_FOOTPRINT {
        return None;
    }
    let mut keys = Vec::with_capacity(count);
    for _ in 0..count {
        if reader.u8()? != 4 {
            return None;
        }
        let key = reader.bin()?;
        if key.is_empty() {
            return None;
        }
        keys.push(key.to_vec());
    }
    keys.dedup();
    Some(keys)
}

fn read_prefer_partitions(reader: &mut Reader<'_>) -> Option<Vec<Vec<u8>>> {
    match reader.u8()? {
        0 => return Some(Vec::new()),
        5 => {}
        _ => return None,
    }
    let count = reader.count(5)?;
    if count > MAX_RAW_PREFER_PARTITIONS {
        return None;
    }
    let mut names = Vec::with_capacity(count);
    for _ in 0..count {
        if reader.u8()? != 4 {
            return None;
        }
        let name = reader.bin()?;
        if name.is_empty() {
            return None;
        }
        names.push(name.to_vec());
    }
    Some(names)
}

fn read_ratio(reader: &mut Reader<'_>) -> Option<u8> {
    match reader.u8()? {
        3 => u8::try_from(reader.i64()?).ok().filter(|v| *v <= 100),
        8 => u8::try_from(reader.u64()?).ok().filter(|v| *v <= 100),
        _ => None,
    }
}

#[derive(Default)]
struct ClaimFields<'a> {
    flow_type: Option<&'a [u8]>,
    states: Vec<Vec<u8>>,
    worker: Option<&'a [u8]>,
    lease_ms: Option<u64>,
    limit: Option<u64>,
    priority: Option<u8>,
    now_ms: Option<u64>,
    block_ms: Option<u64>,
    shape: Option<ClaimReturn>,
    reclaim_expired: Option<bool>,
    reclaim_ratio: Option<u8>,
    partition_key: Option<&'a [u8]>,
    partition_keys: Option<Vec<Vec<u8>>>,
    prefer_partitions: Vec<Vec<u8>>,
    prefer_window_ms: Option<u64>,
    seen: u16,
}

impl<'a> ClaimFields<'a> {
    fn decode(body: &'a [u8], client_clock: bool) -> Option<Self> {
        let mut reader = Reader::new(body);
        if reader.u8()? != 6 {
            return None;
        }
        let count = reader.count(5)?;
        if count > MAX_FAST_ENTRIES {
            return None;
        }
        let mut fields = Self::default();
        for _ in 0..count {
            fields.read_entry(client_clock, &mut reader)?;
        }
        reader.is_empty().then_some(fields)
    }

    fn read_entry(&mut self, client_clock: bool, reader: &mut Reader<'a>) -> Option<()> {
        let key = reader.bin()?;
        let bit = self
            .read_primary(key, reader)
            .or_else(|| self.read_options(key, client_clock, reader))?;
        if self.seen & bit != 0 {
            return None;
        }
        self.seen |= bit;
        Some(())
    }

    fn read_primary(&mut self, key: &[u8], reader: &mut Reader<'a>) -> Option<u16> {
        Some(match key {
            b"type" => {
                if reader.u8()? != 4 {
                    return None;
                }
                self.flow_type = Some(reader.bin()?);
                1 << 0
            }
            b"state" => {
                self.states = read_states_value(reader)?;
                BIT_STATE
            }
            b"states" => {
                self.states = read_states_value(reader)?;
                BIT_STATES
            }
            b"worker" => {
                if reader.u8()? != 4 {
                    return None;
                }
                self.worker = Some(reader.bin()?);
                1 << 3
            }
            b"lease_ms" => {
                self.lease_ms = Some(read_pos_u64_exact(reader)?);
                1 << 4
            }
            b"limit" => {
                self.limit = Some(read_pos_u64_exact(reader)?);
                1 << 5
            }
            b"priority" => {
                self.priority = read_opt_priority(reader).ok()?;
                1 << 6
            }
            _ => return None,
        })
    }

    fn read_options(
        &mut self,
        key: &[u8],
        client_clock: bool,
        reader: &mut Reader<'a>,
    ) -> Option<u16> {
        Some(match key {
            b"now_ms" => {
                self.now_ms = read_now_ms(reader, client_clock).ok()?;
                1 << 7
            }
            b"block_ms" => {
                let value = read_u64_exact(reader)?;
                if value > MAX_BLOCK_MS {
                    return None;
                }
                self.block_ms = Some(value);
                1 << 8
            }
            b"return" => {
                if reader.u8()? != 4 {
                    return None;
                }
                self.shape = Some(read_shape(reader.bin()?)?);
                1 << 9
            }
            b"reclaim_expired" => {
                self.reclaim_expired = Some(read_bool_strict(reader)?);
                1 << 10
            }
            b"reclaim_ratio" => {
                self.reclaim_ratio = Some(read_ratio(reader)?);
                1 << 11
            }
            b"partition_key" => {
                self.partition_key = read_opt_bin(reader).ok()?;
                BIT_PARTITION_KEY
            }
            b"partition_keys" => {
                self.partition_keys = Some(read_partition_keys(reader)?);
                BIT_PARTITION_KEYS
            }
            b"prefer_partitions" => {
                self.prefer_partitions = read_prefer_partitions(reader)?;
                1 << 14
            }
            b"prefer_window_ms" => {
                self.prefer_window_ms = Some(
                    read_pos_u64_exact(reader)
                        .filter(|value| *value <= Preference::MAX_WINDOW_MS)?,
                );
                1 << 15
            }
            _ => return None,
        })
    }
}

/// Decodes a standard typed-map `FLOW.CLAIM_DUE` or `FLOW.RECLAIM` directly
/// into [`ParsedClaim`] without constructing `Term::Map` or `Opts`.
pub(crate) fn fast_claim(name: &str, body: &[u8], client_clock: bool) -> Option<ParsedClaim> {
    let reclaim_only = match name {
        "FLOW.CLAIM_DUE" => false,
        "FLOW.RECLAIM" => true,
        _ => return None,
    };
    let fields = ClaimFields::decode(body, client_clock)?;
    if !reclaim_only && (fields.seen & BIT_STATE != 0) && (fields.seen & BIT_STATES != 0) {
        return None;
    }
    if (fields.seen & BIT_PARTITION_KEY != 0) && (fields.seen & BIT_PARTITION_KEYS != 0) {
        return None;
    }
    let flow_type = fields
        .flow_type
        .filter(|bytes| !bytes.is_empty() && *bytes != schedule::SCHEDULE_TYPE.as_bytes())?;
    let worker = fields
        .worker
        .filter(|bytes| !bytes.is_empty() && bytes.len() <= MAX_WORKER_BYTES)?;
    if fields.partition_key.is_some_and(<[u8]>::is_empty) {
        return None;
    }
    let lease_ms = fields.lease_ms.unwrap_or(DEFAULT_LEASE_MS);
    let limit = fields.limit.unwrap_or(1);
    if limit > MAX_CLAIM_LIMIT {
        return None;
    }
    if fields
        .now_ms
        .is_some_and(|now| now > MAX_EXACT.saturating_sub(lease_ms))
    {
        return None;
    }
    let states = if reclaim_only {
        vec![b"running".to_vec()]
    } else {
        fields.states
    };
    let claim_scope = match fields.partition_keys {
        Some(keys) => (Some(keys), false),
        None => scope(fields.partition_key),
    };
    let part_count = claim_scope.0.as_ref().map_or(0, Vec::len);
    if states.len().max(1) > MAX_FOOTPRINT.checked_div(part_count.max(1)).unwrap_or(0) {
        return None;
    }
    let prefer = if fields.prefer_partitions.is_empty() {
        None
    } else {
        preference(
            &fields.prefer_partitions,
            fields.prefer_window_ms,
            &claim_scope,
        )
        .ok()?
    };
    let (partitions, any_partition) = claim_scope;
    let shape = fields.shape.unwrap_or(ClaimReturn::Records);
    let reclaim_expired = fields.reclaim_expired.unwrap_or(true) && !reclaim_only;
    let ratio = fields.reclaim_ratio.unwrap_or(25);
    let request = ClaimFlows {
        flow_type: flow_type.to_vec(),
        states,
        worker: worker.to_vec(),
        lease_ms,
        limit: usize::try_from(limit).unwrap_or(usize::MAX),
        priority: fields.priority,
        partitions,
        any_partition,
        prefer,
        reclaim: reclaim_expired.then_some(ratio),
        block_ms: fields.block_ms,
        cancellation: None,
        now_ms: fields.now_ms,
        records: Some(Include {
            payload: shape == ClaimReturn::Records,
            max_bytes: DEFAULT_PAYLOAD_MAX_BYTES,
            values: Values::None,
            value_max_bytes: None,
        }),
        governance: ClaimGovernance::default(),
    };
    Some(ParsedClaim { request, shape })
}
