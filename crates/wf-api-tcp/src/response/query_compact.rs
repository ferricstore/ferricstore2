//! Compact `flow_query_result_v1` reply codec (tag `0xA0`, opcode `0x0231`).
//!
//! Encodes `ferric.flow.query.result/v1` record pages and count replies into a
//! fixed-schema binary frame with 20-bit field bitmaps (eliminating repeated
//! ASCII field names across up to 100 records) and backfilled `response_bytes`.
//! Non-result replies (`EXPLAIN`, `EXPLAIN ANALYZE`, or shapes with unknown
//! fields) return `Ok(false)` so the caller falls back cleanly to typed `Term`.

use wf_application::commands::flow::Term;

use super::{ReplyTooLong, STATUS_OK};

const COMPACT_FLOW_QUERY_RESULT: u8 = 0xA0;
const RESULT_CONTRACT: &[u8] = b"ferric.flow.query.result/v1";
const MAX_RECORDS: usize = 100;
const MIN_CURSOR_BYTES: usize = 16;
const MAX_CURSOR_BYTES: usize = 4_096;
const NULL_U32: u32 = 0xFFFF_FFFF;

/// Offset from `payload_start` (`0xA0`) to the `response_bytes` `u64` slot:
/// `1 (tag) + 1 (kind) + 4 (quality) + 8 * 8 (8 usage u64s before response_bytes)`.
const RESPONSE_BYTES_REL_OFFSET: usize = 70;

const USAGE_KEYS: [&[u8]; 11] = [
    b"range_seeks",
    b"range_pages",
    b"scanned_entries",
    b"scanned_bytes",
    b"hydrated_records",
    b"residual_checks",
    b"duplicate_entries",
    b"result_records",
    b"response_bytes",
    b"memory_high_water_bytes",
    b"wall_time_us",
];

fn record_field_bit(key: &[u8]) -> Option<usize> {
    Some(match key {
        b"id" => 0,
        b"type" => 1,
        b"state" => 2,
        b"version" => 3,
        b"priority" => 4,
        b"partition_key" => 5,
        b"created_at_ms" => 6,
        b"updated_at_ms" => 7,
        b"next_run_at_ms" => 8,
        b"lease_deadline_ms" => 9,
        b"attempts" => 10,
        b"run_state" => 11,
        b"max_active_ms" => 12,
        b"parent_flow_id" => 13,
        b"root_flow_id" => 14,
        b"correlation_id" => 15,
        b"attributes" => 16,
        b"state_meta" => 17,
        b"event_id" => 18,
        b"fields" => 19,
        _ => return None,
    })
}

/// Whether `term` is a map of exactly `len` entries: a key the codec has no
/// slot for would otherwise be dropped, so such a reply stays typed (as the
/// Elixir `ResultCodec` refuses it).
fn map_of(term: &Term, len: usize) -> Option<()> {
    matches!(term, Term::Map(entries) if entries.len() == len).then_some(())
}

fn quality_codes(quality: &Term) -> Option<[u8; 4]> {
    map_of(quality, 4)?;
    let exactness = match quality.get(b"exactness")? {
        Term::Bin(b) if b == b"authoritative" => 0,
        Term::Bin(b) if b == b"projected_exact" => 1,
        Term::Bin(b) if b == b"exact" => 2,
        Term::Bin(b) if b == b"not_applicable" => 3,
        _ => return None,
    };
    let freshness = match quality.get(b"freshness")? {
        Term::Bin(b) if b == b"current" => 0,
        Term::Bin(b) if b == b"projection_watermark" => 1,
        Term::Bin(b) if b == b"not_applicable" => 2,
        _ => return None,
    };
    let coverage = match quality.get(b"coverage")? {
        Term::Bin(b) if b == b"complete" => 0,
        Term::Bin(b) if b == b"unavailable" => 1,
        _ => return None,
    };
    let pagination = match quality.get(b"pagination")? {
        Term::Bin(b) if b == b"none" => 0,
        Term::Bin(b) if b == b"complete" => 1,
        Term::Bin(b) if b == b"authenticated_seek" => 2,
        Term::Bin(b) if b == b"live_seek" => 3,
        _ => return None,
    };
    Some([exactness, freshness, coverage, pagination])
}

fn non_neg_u64(term: &Term) -> Option<u64> {
    match term {
        Term::Int(v) if *v >= 0 => u64::try_from(*v).ok(),
        _ => None,
    }
}

fn usage_values(usage: &Term) -> Option<[u64; 11]> {
    map_of(usage, USAGE_KEYS.len())?;
    let mut values = [0_u64; 11];
    for (slot, key) in values.iter_mut().zip(USAGE_KEYS) {
        *slot = non_neg_u64(usage.get(key)?)?;
    }
    let [
        range_seeks,
        range_pages,
        scanned,
        _,
        hydrated,
        residual,
        dup,
        _,
        _,
        _,
        _,
    ] = values;
    let valid = hydrated <= scanned
        && dup <= scanned
        && range_pages <= scanned.saturating_add(range_seeks)
        && residual <= scanned.saturating_mul(12);
    valid.then_some(values)
}

fn encode_page(page: &Term, out: &mut Vec<u8>) -> Option<()> {
    map_of(page, 2)?;
    let has_more = match page.get(b"has_more")? {
        Term::Bool(flag) => *flag,
        _ => return None,
    };
    match (has_more, page.get(b"cursor")?) {
        (false, Term::Nil) => {
            out.push(0);
            out.extend_from_slice(&NULL_U32.to_be_bytes());
            Some(())
        }
        (true, Term::Bin(cursor))
            if (MIN_CURSOR_BYTES..=MAX_CURSOR_BYTES).contains(&cursor.len())
                && cursor.starts_with(b"fqc1_")
                && std::str::from_utf8(cursor).is_ok() =>
        {
            let len = u32::try_from(cursor.len()).ok()?;
            out.push(1);
            out.extend_from_slice(&len.to_be_bytes());
            out.extend_from_slice(cursor);
            Some(())
        }
        _ => None,
    }
}

fn encode_record(record: &Term, out: &mut Vec<u8>) -> Option<()> {
    let Term::Map(entries) = record else {
        return None;
    };
    let mut slots: [Option<&Term>; 20] = [None; 20];
    let mut bitmap = 0_u32;
    for (key, value) in entries {
        let bit = record_field_bit(key)?;
        let mask = 1_u32.checked_shl(u32::try_from(bit).ok()?)?;
        if bitmap & mask != 0 {
            return None;
        }
        bitmap |= mask;
        if let Some(slot) = slots.get_mut(bit) {
            *slot = Some(value);
        }
    }
    out.extend_from_slice(&bitmap.to_be_bytes());
    for value in slots.into_iter().flatten() {
        value.encode(out)?;
    }
    Some(())
}

fn encode_records_shape(term: &Term, usage: &[u64; 11], out: &mut Vec<u8>) -> Option<()> {
    let page = term.get(b"page")?;
    let Term::List(records) = term.get(b"records")? else {
        return None;
    };
    if records.len() > MAX_RECORDS {
        return None;
    }
    let count_u64 = u64::try_from(records.len()).ok()?;
    let [_, _, scanned, _, _, _, _, result_records, _, _, _] = *usage;
    if result_records != count_u64 || count_u64 > scanned {
        return None;
    }
    encode_page(page, out)?;
    let count_u32 = u32::try_from(records.len()).ok()?;
    out.extend_from_slice(&count_u32.to_be_bytes());
    for record in records {
        encode_record(record, out)?;
    }
    Some(())
}

fn encode_count_shape(term: &Term, usage: &[u64; 11], out: &mut Vec<u8>) -> Option<()> {
    let [_, _, _, _, _, _, _, result_records, _, _, _] = *usage;
    if result_records != 1 {
        return None;
    }
    let result = term.get(b"result")?;
    map_of(result, 2)?;
    if !matches!(result.get(b"kind"), Some(Term::Bin(b)) if b.as_slice() == b"count") {
        return None;
    }
    let value = non_neg_u64(result.get(b"value")?)?;
    out.extend_from_slice(&value.to_be_bytes());
    Some(())
}

/// Attempts to encode `term` as a `flow_query_result_v1` (`0xA0`) reply body
/// (including the 2-byte `STATUS_OK` prefix). Returns `Ok(true)` if encoded,
/// or `Ok(false)` (leaving `out` at its initial length) if `term` should be
/// sent as a standard typed `Term` (such as `EXPLAIN` or `EXPLAIN ANALYZE`).
pub(crate) fn encode_compact_query_result(
    term: &Term,
    out: &mut Vec<u8>,
) -> Result<bool, ReplyTooLong> {
    if !matches!(term.get(b"version"), Some(Term::Bin(b)) if b.as_slice() == RESULT_CONTRACT) {
        return Ok(false);
    }
    let (Some(quality), Some(usage)) = (
        term.get(b"quality").and_then(quality_codes),
        term.get(b"usage").and_then(usage_values),
    ) else {
        return Ok(false);
    };
    // A page has version, records, page, quality and usage; a count has
    // version, result, quality and usage.
    let kind: u8 = if term.get(b"records").is_some() && map_of(term, 5).is_some() {
        0
    } else if term.get(b"result").is_some() && map_of(term, 4).is_some() {
        1
    } else {
        return Ok(false);
    };
    let saved_len = out.len();
    out.extend_from_slice(&STATUS_OK.to_be_bytes());
    let payload_start = out.len();
    out.push(COMPACT_FLOW_QUERY_RESULT);
    out.push(kind);
    out.extend_from_slice(&quality);
    for value in usage {
        out.extend_from_slice(&value.to_be_bytes());
    }
    let ok = if kind == 0 {
        encode_records_shape(term, &usage, out).is_some()
    } else {
        encode_count_shape(term, &usage, out).is_some()
    };
    if !ok {
        out.truncate(saved_len);
        return Ok(false);
    }
    let payload_len = out.len().saturating_sub(payload_start);
    let Ok(payload_u64) = u64::try_from(payload_len) else {
        out.truncate(saved_len);
        return Err(ReplyTooLong);
    };
    if i64::try_from(payload_u64).is_err() {
        out.truncate(saved_len);
        return Err(ReplyTooLong);
    }
    let start = payload_start.saturating_add(RESPONSE_BYTES_REL_OFFSET);
    let end = start.saturating_add(8);
    if let Some(slot) = out.get_mut(start..end) {
        slot.copy_from_slice(&payload_u64.to_be_bytes());
    }
    Ok(true)
}

#[cfg(test)]
mod tests;
