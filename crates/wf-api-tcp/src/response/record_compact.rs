//! Compact `flow_record_v1` reply codec (tag `0x84`, opcode `0x0202`).
//!
//! Replaces up to 41 standard Flow record field names with 1-byte field ids
//! (`1..=41`), encoding any extension key with prefix `0` + length-prefixed
//! bytes. Non-map replies (such as `Term::Nil` for a missing Flow) return
//! `Ok(false)` so the caller sends the standard typed reply with `flags = 0`.

#[cfg(test)]
use wf_application::commands::flow::Term;

use crate::codec::{MAX_DEPTH, MAX_ITEMS, Reader, skip_term};

use super::{ReplyTooLong, STATUS_OK};

const COMPACT_FLOW_RECORD: u8 = 0x84;

/// Maps a Flow record map key to its compact `flow_record_v1` 1-based field id
/// (exact order shared with Python, TypeScript, Elixir, and Go SDKs), or `0`
/// for keys encoded inline as binary.
fn field_id(key: &[u8]) -> u8 {
    match key {
        b"id" => 1,
        b"type" => 2,
        b"state" => 3,
        b"version" => 4,
        b"priority" => 5,
        b"partition_key" => 6,
        b"payload_ref" => 7,
        b"result_ref" => 8,
        b"error_ref" => 9,
        b"payload" => 10,
        b"result" => 11,
        b"error" => 12,
        b"created_at_ms" => 13,
        b"updated_at_ms" => 14,
        b"next_run_at_ms" => 15,
        b"lease_deadline_ms" => 16,
        b"lease_owner" => 17,
        b"lease_token" => 18,
        b"fencing_token" => 19,
        b"attempts" => 20,
        b"history_max_events" => 21,
        b"history_hot_max_events" => 22,
        b"child_groups" => 23,
        b"parent_flow_id" => 24,
        b"parent_partition_key" => 25,
        b"root_flow_id" => 26,
        b"correlation_id" => 27,
        b"terminal_retention_until_ms" => 28,
        b"ttl_ms" => 29,
        b"retention_ttl_ms" => 30,
        b"run_state" => 31,
        b"value_refs" => 32,
        b"values" => 33,
        b"payload_omitted" => 34,
        b"payload_size" => 35,
        b"result_omitted" => 36,
        b"result_size" => 37,
        b"error_omitted" => 38,
        b"error_size" => 39,
        b"max_attempts" => 40,
        b"attributes" => 41,
        _ => 0,
    }
}

/// Attempts to encode `term` as a `flow_record_v1` (`0x84`) reply body
/// (including the 2-byte `STATUS_OK` prefix). Returns `Ok(false)` (leaving
/// `out` untouched) when `term` is not a Flow record map with its `id`,
/// `type` and `state` (e.g. `Term::Nil`), as the Elixir encoder does.
#[cfg(test)]
pub(crate) fn encode_compact_flow_record(
    term: &Term,
    out: &mut Vec<u8>,
) -> Result<bool, ReplyTooLong> {
    let Term::Map(entries) = term else {
        return Ok(false);
    };
    let has = |name: &[u8]| entries.iter().any(|(key, _)| key.as_slice() == name);
    if !(has(b"id") && has(b"type") && has(b"state")) {
        return Ok(false);
    }
    let count = u32::try_from(entries.len()).map_err(|_| ReplyTooLong)?;
    let saved_len = out.len();
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    out.push(COMPACT_FLOW_RECORD);
    out.extend_from_slice(&count.to_be_bytes());
    for (key, value) in entries {
        let id = field_id(key);
        out.push(id);
        if id == 0 {
            let Ok(len) = u32::try_from(key.len()) else {
                out.truncate(saved_len);
                return Err(ReplyTooLong);
            };
            out.extend_from_slice(&len.to_be_bytes());
            out.extend_from_slice(key);
        }
        if value.encode(out).is_none() {
            out.truncate(saved_len);
            return Err(ReplyTooLong);
        }
    }
    Ok(true)
}

/// Transcodes a pre-encoded FSNP typed-map `FLOW.GET` payload straight into a
/// `flow_record_v1` (`0x84`) reply body (including `STATUS_OK`) without
/// allocating an intermediate [`Term`] tree (Wave 10C).
pub(crate) fn encode_compact_flow_record_from_typed(
    typed: &[u8],
    out: &mut Vec<u8>,
) -> Result<bool, ReplyTooLong> {
    let mut reader = Reader::new(typed);
    if reader.u8() != Some(6) {
        return Ok(false);
    }
    let Some(count) = reader.u32() else {
        return Ok(false);
    };
    let saved_len = out.len();
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    out.push(COMPACT_FLOW_RECORD);
    out.extend_from_slice(&count.to_be_bytes());
    let (mut has_id, mut has_type, mut has_state) = (false, false, false);
    let mut budget = MAX_ITEMS;
    for _ in 0..count {
        let Some(key) = reader.bin() else {
            out.truncate(saved_len);
            return Ok(false);
        };
        let Ok(value_slice) = skip_term(&mut reader, MAX_DEPTH, &mut budget) else {
            out.truncate(saved_len);
            return Ok(false);
        };
        let id = field_id(key);
        has_id |= id == 1;
        has_type |= id == 2;
        has_state |= id == 3;
        out.push(id);
        if id == 0 {
            let Ok(len) = u32::try_from(key.len()) else {
                out.truncate(saved_len);
                return Err(ReplyTooLong);
            };
            out.extend_from_slice(&len.to_be_bytes());
            out.extend_from_slice(key);
        }
        out.extend_from_slice(value_slice);
    }
    if !(reader.is_empty() && has_id && has_type && has_state) {
        out.truncate(saved_len);
        return Ok(false);
    }
    Ok(true)
}
