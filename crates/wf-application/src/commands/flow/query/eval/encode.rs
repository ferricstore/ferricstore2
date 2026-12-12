//! Direct wire encoders for `FLOW.QUERY` replies (`flow_query_result_v1`
//! `0xA0` compact frames and FSNP typed-map frames) bypassing intermediate
//! `Term` trees entirely (Wave 10F).

mod row;
#[cfg(test)]
mod tests;

use std::ops::Range;
use std::sync::Arc;

use super::super::cursor::{self, Key};
use super::super::field::Selector;
use super::super::fql::{Mode, Shape, Source};
use super::super::{Query, answer};
use super::RowRef;

pub use row::encode_row_into;

const COMPACT_FLOW_QUERY_RESULT: u8 = 0xA0;
const RESULT_CONTRACT: &[u8] = b"ferric.flow.query.result/v1";
const MAX_COMPACT_RECORDS: usize = 100;
const NULL_U32: u32 = 0xFFFF_FFFF;
/// Offset from start of the `0xA0` payload to the `response_bytes` `u64` slot:
/// `1 (tag) + 1 (kind) + 4 (quality) + 8 * 8 (8 usage u64s)`.
const RESPONSE_BYTES_OFFSET: usize = 70;

/// Pre-encoded `FLOW.QUERY` reply payload (without the 2-byte `STATUS_OK`
/// prefix): either a compact `0xA0` (`flow_query_result_v1`) frame or a
/// standard FSNP typed-value `Term` frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedQuery {
    /// Whether `bytes` uses `flow_query_result_v1` (`0xA0`, `FLAG_CUSTOM_PAYLOAD`).
    pub compact: bool,
    /// Complete wire payload bytes.
    pub bytes: Arc<[u8]>,
}

/// Target wire encoding for zero-`Term` query row and reply encoding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WireFormat {
    /// Compact `flow_query_result_v1` (`0xA0`).
    Compact,
    /// Standard FSNP typed-map `Term` encoding.
    Typed,
}

impl WireFormat {
    /// Selects `Compact` when requested by the client and permitted by `query`.
    #[must_use]
    pub fn select(query: &Query, want_compact: bool) -> Self {
        if want_compact
            && query.mode == Mode::Execute
            && query.limit.unwrap_or(1) <= MAX_COMPACT_RECORDS
        {
            Self::Compact
        } else {
            Self::Typed
        }
    }
}

/// Flat slab buffering pre-encoded winning rows with zero per-row allocations.
#[derive(Default)]
pub struct RowSlab {
    bytes: Vec<u8>,
}

impl RowSlab {
    /// Allocates a slab sized for `capacity` bytes.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(capacity),
        }
    }

    /// Encodes `row` directly into the slab, returning its byte range.
    pub fn push_row(
        &mut self,
        format: WireFormat,
        row: &RowRef<'_>,
        projection: Option<&[Selector]>,
    ) -> Option<Range<usize>> {
        let start = self.bytes.len();
        if encode_row_into(format, row, projection, &mut self.bytes).is_none() {
            self.bytes.truncate(start);
            return None;
        }
        Some(start..self.bytes.len())
    }

    /// Borrows a previously encoded row range.
    #[must_use]
    pub fn slice(&self, range: Range<usize>) -> &[u8] {
        self.bytes.get(range).unwrap_or_default()
    }
}

fn count_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn put_key(out: &mut Vec<u8>, key: &[u8]) -> Option<()> {
    out.extend_from_slice(&u32::try_from(key.len()).ok()?.to_be_bytes());
    out.extend_from_slice(key);
    Some(())
}

fn put_bin_entry(out: &mut Vec<u8>, key: &[u8], val: &[u8]) -> Option<()> {
    put_key(out, key)?;
    out.push(4);
    put_key(out, val)
}

fn put_u64_entry(out: &mut Vec<u8>, key: &[u8], val: u64) -> Option<()> {
    put_key(out, key)?;
    out.push(3);
    out.extend_from_slice(&i64::try_from(val).unwrap_or(i64::MAX).to_be_bytes());
    Some(())
}

fn pagination_code(query: &Query, has_more: bool) -> (u8, &'static [u8]) {
    match (query.shape, query.source) {
        (Shape::Point | Shape::Count, _) => (0, b"none"),
        (_, Source::Events) if has_more => (2, b"authenticated_seek"),
        (_, Source::Events) => (1, b"complete"),
        _ => (3, b"live_seek"),
    }
}

fn write_compact_header(
    out: &mut Vec<u8>,
    kind: u8,
    pagination: u8,
    (scanned, results, checks): (u64, u64, u64),
) {
    out.push(COMPACT_FLOW_QUERY_RESULT);
    out.push(kind);
    out.extend_from_slice(&[0, 0, 0, pagination]);
    let usage = [
        1_u64,
        u64::from(scanned > 0),
        scanned,
        0,
        0,
        checks,
        0,
        results,
        0,
        0,
        0,
    ];
    for val in usage {
        out.extend_from_slice(&val.to_be_bytes());
    }
}

fn backfill_compact_response_bytes(out: &mut [u8]) -> Option<()> {
    let payload_len = u64::try_from(out.len()).ok()?;
    let _ = i64::try_from(payload_len).ok()?;
    let end = RESPONSE_BYTES_OFFSET.checked_add(8)?;
    out.get_mut(RESPONSE_BYTES_OFFSET..end)?
        .copy_from_slice(&payload_len.to_be_bytes());
    Some(())
}

fn write_typed_quality(out: &mut Vec<u8>, pagination: &[u8]) -> Option<()> {
    out.push(6);
    out.extend_from_slice(&4_u32.to_be_bytes());
    put_bin_entry(out, b"coverage", b"complete")?;
    put_bin_entry(out, b"exactness", b"authoritative")?;
    put_bin_entry(out, b"freshness", b"current")?;
    put_bin_entry(out, b"pagination", pagination)
}

fn write_typed_usage(out: &mut Vec<u8>, (scanned, results, checks): (u64, u64, u64)) -> Option<()> {
    out.push(6);
    out.extend_from_slice(&11_u32.to_be_bytes());
    put_u64_entry(out, b"duplicate_entries", 0)?;
    put_u64_entry(out, b"hydrated_records", 0)?;
    put_u64_entry(out, b"memory_high_water_bytes", 0)?;
    put_u64_entry(out, b"range_pages", u64::from(scanned > 0))?;
    put_u64_entry(out, b"range_seeks", 1)?;
    put_u64_entry(out, b"residual_checks", checks)?;
    put_u64_entry(out, b"response_bytes", 0)?;
    put_u64_entry(out, b"result_records", results)?;
    put_u64_entry(out, b"scanned_bytes", 0)?;
    put_u64_entry(out, b"scanned_entries", scanned)?;
    put_u64_entry(out, b"wall_time_us", 0)
}

/// Encodes a `Shape::Count` reply directly into `format` without building
/// `Term` maps. Falls back cleanly for non-`Execute` modes (`EXPLAIN`).
#[must_use]
pub fn encode_count(
    format: WireFormat,
    query: &Query,
    total: usize,
    scanned: usize,
) -> Option<EncodedQuery> {
    if query.mode != Mode::Execute {
        let term = answer::count_with_usage(query, total, scanned);
        let mut out = Vec::with_capacity(term.encoded_len());
        term.encode(&mut out)?;
        return Some(EncodedQuery {
            compact: false,
            bytes: Arc::from(out),
        });
    }
    let checks = count_u64(scanned.saturating_mul(query.predicates.len().min(12)));
    let usage = (count_u64(scanned.max(1)), 1_u64, checks);
    let total_u64 = count_u64(total);
    let (pag_code, pag_name) = pagination_code(query, false);
    match format {
        WireFormat::Compact => {
            let mut out = Vec::with_capacity(102);
            write_compact_header(&mut out, 1, pag_code, usage);
            out.extend_from_slice(&total_u64.to_be_bytes());
            backfill_compact_response_bytes(&mut out)?;
            Some(EncodedQuery {
                compact: true,
                bytes: Arc::from(out),
            })
        }
        WireFormat::Typed => {
            let mut out = Vec::with_capacity(420);
            out.push(6);
            out.extend_from_slice(&4_u32.to_be_bytes());
            put_key(&mut out, b"quality")?;
            write_typed_quality(&mut out, pag_name)?;
            put_key(&mut out, b"result")?;
            out.push(6);
            out.extend_from_slice(&2_u32.to_be_bytes());
            put_bin_entry(&mut out, b"kind", b"count")?;
            put_u64_entry(&mut out, b"value", total_u64)?;
            put_key(&mut out, b"usage")?;
            write_typed_usage(&mut out, usage)?;
            put_bin_entry(&mut out, b"version", RESULT_CONTRACT)?;
            Some(EncodedQuery {
                compact: false,
                bytes: Arc::from(out),
            })
        }
    }
}

/// Encodes a `Shape::Point` or `Shape::Collection` page directly into `format`,
/// streaming the `row_count` pre-filtered winners via `write_rows`.
pub fn encode_page(
    format: WireFormat,
    query: &Query,
    has_more: bool,
    last_sort_key: Option<&[u8]>,
    (key, now_ms): (&Key, u64),
    (scanned, row_count, est_row_bytes): (usize, usize, usize),
    write_rows: impl FnOnce(&mut Vec<u8>) -> Option<()>,
) -> Option<EncodedQuery> {
    let next = if has_more && query.mode == Mode::Execute {
        last_sort_key.map(|last| cursor::issue(key, query.digest(), now_ms, last))
    } else {
        None
    };
    let next_present = next.is_some();
    let checks = count_u64(scanned.saturating_mul(query.predicates.len().min(12)));
    let usage = (
        count_u64(scanned.max(row_count)),
        count_u64(row_count),
        checks,
    );
    let (pag_code, pag_name) = pagination_code(query, next_present);
    let cursor_bytes = next.as_deref();
    let cursor_len = cursor_bytes.map_or(0, <[u8]>::len);
    match format {
        WireFormat::Compact => {
            if row_count > MAX_COMPACT_RECORDS {
                return None;
            }
            let mut out = Vec::with_capacity(
                112_usize
                    .saturating_add(cursor_len)
                    .saturating_add(est_row_bytes),
            );
            write_compact_header(&mut out, 0, pag_code, usage);
            match cursor_bytes {
                None => {
                    out.push(0);
                    out.extend_from_slice(&NULL_U32.to_be_bytes());
                }
                Some(cursor) => {
                    out.push(1);
                    out.extend_from_slice(&u32::try_from(cursor.len()).ok()?.to_be_bytes());
                    out.extend_from_slice(cursor);
                }
            }
            out.extend_from_slice(&u32::try_from(row_count).ok()?.to_be_bytes());
            write_rows(&mut out)?;
            backfill_compact_response_bytes(&mut out)?;
            Some(EncodedQuery {
                compact: true,
                bytes: Arc::from(out),
            })
        }
        WireFormat::Typed => {
            let mut out = Vec::with_capacity(
                448_usize
                    .saturating_add(cursor_len)
                    .saturating_add(est_row_bytes),
            );
            out.push(6);
            out.extend_from_slice(&5_u32.to_be_bytes());
            put_key(&mut out, b"page")?;
            out.push(6);
            out.extend_from_slice(&2_u32.to_be_bytes());
            if let Some(cursor) = cursor_bytes {
                put_bin_entry(&mut out, b"cursor", cursor)?;
            } else {
                put_key(&mut out, b"cursor")?;
                out.push(0);
            }
            put_key(&mut out, b"has_more")?;
            out.push(if next_present { 1 } else { 2 });
            put_key(&mut out, b"quality")?;
            write_typed_quality(&mut out, pag_name)?;
            put_key(&mut out, b"records")?;
            out.push(5);
            out.extend_from_slice(&u32::try_from(row_count).ok()?.to_be_bytes());
            write_rows(&mut out)?;
            put_key(&mut out, b"usage")?;
            write_typed_usage(&mut out, usage)?;
            put_bin_entry(&mut out, b"version", RESULT_CONTRACT)?;
            Some(EncodedQuery {
                compact: false,
                bytes: Arc::from(out),
            })
        }
    }
}
