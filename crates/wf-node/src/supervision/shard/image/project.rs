//! Zero-copy selective field scanners over cold Flow images (ADR-016).
//!
//! Cold images carry `[record_len: u32_be][record_bytes][history_count: u32_be]
//! [history_last: u32_be][packed_history]`. Scanning `record_bytes` directly
//! lets `FLOW.QUERY`, `FLOW.STATS`/`ATTRIBUTES`, and `FLOW.VALUE.MGET` inspect
//! only the fields they need without decoding `WorkflowRecord`, `History`,
//! payloads, governance, or retained versions.

use wf_application::commands::flow::Term;
use wf_application::commands::flow::create::MaxActive;
use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::flow::query::eval::{
    AttrSource, RowRef, StateMetaSource, split_wire_term,
};
use wf_application::commands::flow::record::RETAINED_NAMED;
use wf_application::commands::flow::value::ValueRef;
use wf_storage::cold::{ColdStore, Location};

use super::super::command::{Malformed, Reader};
use super::{KINDS, values};

const EMPTY_WIRE_MAP: [u8; 5] = [6, 0, 0, 0, 0];

/// A single value extracted from a cold Flow image for `FLOW.VALUE.MGET`.
pub(crate) enum ExtractedValue {
    Bytes(Vec<u8>),
    Omitted(u64),
}

#[derive(Clone, Copy)]
enum ColdSlot<'a> {
    None,
    Bytes(&'a [u8]),
    OnDisk(Location),
}

fn record_slice(cold_image: &[u8]) -> Result<&[u8], Malformed> {
    let (len_bytes, rest) = cold_image.split_first_chunk::<4>().ok_or(Malformed)?;
    let len = usize::try_from(u32::from_be_bytes(*len_bytes)).map_err(|_| Malformed)?;
    rest.get(..len).ok_or(Malformed)
}

fn opt_bin<'a>(reader: &mut Reader<'a>) -> Result<Option<&'a [u8]>, Malformed> {
    match reader.u8()? {
        0 => Ok(None),
        1 => Ok(Some(reader.bin()?)),
        _ => Err(Malformed),
    }
}

fn read_lease_deadline(reader: &mut Reader<'_>) -> Result<u64, Malformed> {
    match reader.u8()? {
        0 => Ok(0),
        1 => {
            let _ = reader.bin()?;
            let _ = reader.bin()?;
            reader.u64()
        }
        _ => Err(Malformed),
    }
}

fn read_slot<'a>(reader: &mut Reader<'a>) -> Result<ColdSlot<'a>, Malformed> {
    match reader.u8()? {
        0 => Ok(ColdSlot::None),
        1 => Ok(ColdSlot::Bytes(reader.bin()?)),
        3 => Ok(ColdSlot::OnDisk(Location {
            file: reader.u64()?,
            offset: reader.u64()?,
            length: u32::from_be_bytes(reader.array()?),
        })),
        _ => Err(Malformed),
    }
}

fn skip_witness(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    let kind = usize::from(reader.u8()?);
    if kind >= KINDS.len() {
        return Err(Malformed);
    }
    let _ = reader.take(16)?;
    Ok(())
}

fn read_max_active(reader: &mut Reader<'_>) -> Result<Option<MaxActive>, Malformed> {
    match reader.u8()? {
        0 => Ok(None),
        1 => Ok(Some(MaxActive::Ms(reader.u64()?))),
        2 => Ok(Some(MaxActive::Infinity)),
        _ => Err(Malformed),
    }
}

fn read_wire_term<'a>(reader: &mut Reader<'a>) -> Result<&'a [u8], Malformed> {
    let (slice, rest) = split_wire_term(reader.0).ok_or(Malformed)?;
    reader.0 = rest;
    Ok(slice)
}

fn read_u32(reader: &mut Reader<'_>) -> Result<u32, Malformed> {
    Ok(u32::from_be_bytes(reader.array()?))
}

fn skip_meta_prefix(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    for _ in 0..4 {
        let _ = opt_bin(reader)?;
    }
    let _ = (reader.take(8)?, read_max_active(reader)?, reader.take(16)?);
    Ok(())
}

fn skip_named_values(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    for _ in 0..read_u32(reader)? {
        let _ = (reader.bin()?, reader.take(8)?, reader.bin()?);
    }
    Ok(())
}

fn skip_after_versions_to_indexed(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    let _ = (reader.optional_u64()?, reader.optional_u64()?);
    for _ in 0..read_u32(reader)? {
        let _ = (reader.bin()?, reader.bin()?);
    }
    let _ = (read_wire_term(reader)?, opt_bin(reader)?);
    Ok(())
}

fn skip_indexed_to_retained(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    for _ in 0..read_u32(reader)? {
        let _ = reader.bin()?;
    }
    let _ = (opt_bin(reader)?, opt_bin(reader)?);
    for _ in 0..read_u32(reader)? {
        let _ = (reader.bin()?, reader.bin()?);
    }
    Ok(())
}

fn skip_record_to_values(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    let _ = (reader.bin()?, reader.bin()?, reader.u8()?);
    let _ = (reader.bin()?, reader.bin()?, reader.take(40)?);
    let _ = (reader.optional_u64()?, opt_bin(reader)?);
    let _ = read_lease_deadline(reader)?;
    Ok(())
}

fn read_meta_sources<'a>(
    reader: &mut Reader<'a>,
    need_state_meta: bool,
    exact_attrs: bool,
) -> Result<(AttrSource<'a>, StateMetaSource<'a>), Malformed> {
    if need_state_meta {
        let attrs = read_wire_term(reader)?;
        return Ok((
            AttrSource::Wire(attrs),
            StateMetaSource::Wire(read_wire_term(reader)?),
        ));
    }
    let attrs = if exact_attrs {
        read_wire_term(reader)?
    } else {
        reader.0
    };
    Ok((AttrSource::Wire(attrs), StateMetaSource::None))
}

/// Scans all 18 FQL1 run fields directly out of a cold Flow image with zero
/// heap allocations, stopping immediately after `state_meta`.
pub(in crate::supervision::shard) fn scan_query_row(
    cold_image: &[u8],
) -> Result<RowRef<'_>, Malformed> {
    scan_query_row_selective(cold_image, true, true)
}

/// Selective variant of [`scan_query_row`]: skips `state_meta` wire scanning
/// when `!need_state_meta`, and skips `attributes` framing (`exact_attrs =
/// false`, `Shape::Count` only) so `wire::map_get` scans attributes once.
pub(in crate::supervision::shard) fn scan_query_row_selective(
    cold_image: &[u8],
    need_state_meta: bool,
    exact_attrs: bool,
) -> Result<RowRef<'_>, Malformed> {
    let mut reader = Reader(record_slice(cold_image)?);
    let (partition_key, id, priority) = (reader.bin()?, reader.bin()?, reader.u8()?);
    let (flow_type, state) = (reader.bin()?, reader.bin()?);
    let (version, _fence, attempts) = (reader.u64()?, reader.u64()?, reader.u64()?);
    let (created_at_ms, updated_at_ms) = (reader.u64()?, reader.u64()?);
    let (next_run_at_ms, run_state) = (reader.optional_u64()?, opt_bin(&mut reader)?);
    let lease_deadline_ms = read_lease_deadline(&mut reader)?;
    for _ in 0..3 {
        let _ = values::validate(&mut reader)?;
    }
    skip_witness(&mut reader)?;
    let mut row = RowRef {
        id,
        partition_key,
        flow_type,
        state,
        version,
        priority,
        created_at_ms,
        updated_at_ms,
        next_run_at_ms,
        lease_deadline_ms,
        attempts,
        run_state,
        max_active_ms: None,
        parent_flow_id: None,
        root_flow_id: None,
        correlation_id: None,
        attributes: AttrSource::None,
        state_meta: StateMetaSource::None,
    };
    match reader.u8()? {
        0 => Ok(row),
        1 => {
            row.parent_flow_id = opt_bin(&mut reader)?;
            let _ = opt_bin(&mut reader)?;
            row.root_flow_id = opt_bin(&mut reader)?;
            row.correlation_id = opt_bin(&mut reader)?;
            let _ = reader.take(8)?;
            row.max_active_ms = read_max_active(&mut reader)?;
            let _ = reader.take(16)?;
            (row.attributes, row.state_meta) =
                read_meta_sources(&mut reader, need_state_meta, exact_attrs)?;
            Ok(row)
        }
        _ => Err(Malformed),
    }
}

fn decode_attributes_wire(bytes: &[u8]) -> Result<Attributes, Malformed> {
    if bytes == EMPTY_WIRE_MAP {
        return Ok(Attributes::new());
    }
    let (Term::Map(entries), rest) = Term::decode(bytes).ok_or(Malformed)? else {
        return Err(Malformed);
    };
    if !rest.is_empty() {
        return Err(Malformed);
    }
    entries
        .into_iter()
        .map(|(k, v)| Ok((String::from_utf8(k).map_err(|_| Malformed)?, v)))
        .collect()
}

/// Decodes only `attributes` and `indexed_attributes` from a cold Flow image
/// for `FLOW.STATS`, `FLOW.ATTRIBUTES`, and `FLOW.ATTRIBUTE_VALUES`.
pub(in crate::supervision::shard) fn scan_attributes(
    cold_image: &[u8],
) -> Result<(Attributes, Vec<String>), Malformed> {
    let mut reader = Reader(record_slice(cold_image)?);
    skip_record_to_values(&mut reader)?;
    for _ in 0..3 {
        let _ = values::validate(&mut reader)?;
    }
    skip_witness(&mut reader)?;
    match reader.u8()? {
        0 => return Ok((Attributes::new(), Vec::new())),
        1 => {}
        _ => return Err(Malformed),
    }
    skip_meta_prefix(&mut reader)?;
    let attrs_wire = read_wire_term(&mut reader)?;
    let attributes = decode_attributes_wire(attrs_wire)?;
    let _ = read_wire_term(&mut reader)?; // state_meta
    skip_named_values(&mut reader)?;
    let _ = reader.take(24)?; // payload/result/error versions
    skip_after_versions_to_indexed(&mut reader)?;
    let count = read_u32(&mut reader)?;
    let mut indexed = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
    for _ in 0..count {
        indexed.push(String::from_utf8(reader.bin()?.to_vec()).map_err(|_| Malformed)?);
    }
    Ok((attributes, indexed))
}

fn outcome_from_slice(bytes: &[u8], max_bytes: u64) -> ExtractedValue {
    let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if size > max_bytes {
        ExtractedValue::Omitted(size)
    } else {
        ExtractedValue::Bytes(bytes.to_vec())
    }
}

fn resolve_slot(store: &ColdStore, slot: ColdSlot<'_>, max_bytes: u64) -> Option<ExtractedValue> {
    match slot {
        ColdSlot::None => None,
        ColdSlot::Bytes(bytes) => Some(outcome_from_slice(bytes, max_bytes)),
        ColdSlot::OnDisk(loc) => {
            let size = u64::from(loc.length);
            if size > max_bytes {
                return Some(ExtractedValue::Omitted(size));
            }
            store.read(loc).ok().map(ExtractedValue::Bytes)
        }
    }
}

fn find_retained(
    reader: &mut Reader<'_>,
    want_kind: u8,
    want_name: &[u8],
    want_version: u64,
    max_bytes: u64,
) -> Option<ExtractedValue> {
    let count = read_u32(reader).ok()?;
    for _ in 0..count {
        let kind = reader.u8().ok()?;
        let name = reader.bin().ok()?;
        let version = reader.u64().ok()?;
        let bytes = reader.bin().ok()?;
        if kind == want_kind && name == want_name && version == want_version {
            return Some(outcome_from_slice(bytes, max_bytes));
        }
    }
    None
}

/// Extracts a single requested value from a cold Flow image without decoding
/// the record, history, attributes, or unrelated values.
pub(crate) fn extract_cold_value(
    cold_image: &[u8],
    store: &ColdStore,
    target: &ValueRef,
    max_bytes: u64,
) -> Option<ExtractedValue> {
    let mut reader = Reader(record_slice(cold_image).ok()?);
    skip_record_to_values(&mut reader).ok()?;
    let payload = read_slot(&mut reader).ok()?;
    let result = read_slot(&mut reader).ok()?;
    let error = read_slot(&mut reader).ok()?;
    skip_witness(&mut reader).ok()?;
    let has_meta = reader.u8().ok()?;
    if has_meta == 0 {
        return match target {
            ValueRef::Flow { kind, version, .. } if *version == 1 => {
                let slot = match *kind {
                    b'p' => payload,
                    b'r' => result,
                    _ => error,
                };
                resolve_slot(store, slot, max_bytes)
            }
            _ => None,
        };
    }
    if has_meta != 1 {
        return None;
    }
    skip_meta_prefix(&mut reader).ok()?;
    let _ = read_wire_term(&mut reader).ok()?; // attributes
    let _ = read_wire_term(&mut reader).ok()?; // state_meta
    match target {
        ValueRef::Named { name, version, .. } => {
            let count = read_u32(&mut reader).ok()?;
            for _ in 0..count {
                let entry_name = reader.bin().ok()?;
                let entry_ver = reader.u64().ok()?;
                let bytes = reader.bin().ok()?;
                if entry_name == name.as_slice() && entry_ver == *version {
                    return Some(outcome_from_slice(bytes, max_bytes));
                }
            }
            let _ = reader.take(24).ok()?;
            skip_after_versions_to_indexed(&mut reader).ok()?;
            skip_indexed_to_retained(&mut reader).ok()?;
            find_retained(&mut reader, RETAINED_NAMED, name, *version, max_bytes)
        }
        ValueRef::Flow { kind, version, .. } => {
            skip_named_values(&mut reader).ok()?;
            let p_ver = reader.u64().ok()?;
            let r_ver = reader.u64().ok()?;
            let e_ver = reader.u64().ok()?;
            let (slot, stored_ver) = match *kind {
                b'p' => (payload, p_ver),
                b'r' => (result, r_ver),
                _ => (error, e_ver),
            };
            if stored_ver == *version {
                return resolve_slot(store, slot, max_bytes);
            }
            skip_after_versions_to_indexed(&mut reader).ok()?;
            skip_indexed_to_retained(&mut reader).ok()?;
            find_retained(&mut reader, *kind, b"", *version, max_bytes)
        }
        ValueRef::Shared => None,
    }
}
