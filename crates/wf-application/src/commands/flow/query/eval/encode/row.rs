//! Zero-`Term` wire encoder for individual FQL1 query rows (`RowRef`) in both
//! compact (`flow_query_result_v1` `0xA0`) and standard FSNP typed-map forms.

use super::super::super::super::create::MaxActive;
use super::super::super::super::meta;
use super::super::super::super::term::Term;
use super::super::super::field::{Field, Selector};
use super::super::{AttrSource, RowRef, StateMetaSource, wire};
use super::WireFormat;

const BIT_MAX_ACTIVE_MS: u32 = 1 << 12;
const BIT_ATTRIBUTES: u32 = 1 << 16;
const BIT_STATE_META: u32 = 1 << 17;

/// Bit positions for all 15 always-present fields in a full run query row.
const FULL_ALWAYS_MASK: u32 = 0x0000_EFFF;

/// All 18 run-field bits in exact alphabetical key order (matching `project_row`).
const TYPED_ORDER: [(u8, &[u8]); 18] = [
    (10, b"attempts"),
    (16, b"attributes"),
    (15, b"correlation_id"),
    (6, b"created_at_ms"),
    (0, b"id"),
    (9, b"lease_deadline_ms"),
    (12, b"max_active_ms"),
    (8, b"next_run_at_ms"),
    (13, b"parent_flow_id"),
    (5, b"partition_key"),
    (4, b"priority"),
    (14, b"root_flow_id"),
    (11, b"run_state"),
    (2, b"state"),
    (17, b"state_meta"),
    (1, b"type"),
    (7, b"updated_at_ms"),
    (3, b"version"),
];

#[derive(Clone, Copy)]
enum ValRef<'a> {
    Term(&'a Term),
    Wire(&'a [u8]),
}

impl ValRef<'_> {
    fn encode(self, out: &mut Vec<u8>) -> Option<()> {
        match self {
            Self::Term(term) => term.encode(out),
            Self::Wire(bytes) => {
                out.extend_from_slice(bytes);
                Some(())
            }
        }
    }
}

enum AttrEncoding<'a> {
    None,
    Full(AttrSource<'a>),
    Subset(Vec<(&'a str, ValRef<'a>)>),
}

enum StateMetaEncoding<'a> {
    None,
    Full(StateMetaSource<'a>),
    Subset(Vec<(&'a str, &'a str, ValRef<'a>)>),
}

fn put_len_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Option<()> {
    out.extend_from_slice(&u32::try_from(bytes.len()).ok()?.to_be_bytes());
    out.extend_from_slice(bytes);
    Some(())
}

fn put_bin(out: &mut Vec<u8>, bytes: &[u8]) -> Option<()> {
    out.push(4);
    put_len_bytes(out, bytes)
}

fn put_opt_bin(out: &mut Vec<u8>, value: Option<&[u8]>) -> Option<()> {
    if let Some(bytes) = value {
        put_bin(out, bytes)
    } else {
        out.push(0);
        Some(())
    }
}

fn put_i64(out: &mut Vec<u8>, value: i64) {
    out.push(3);
    out.extend_from_slice(&value.to_be_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    put_i64(out, i64::try_from(value).unwrap_or(i64::MAX));
}

fn put_opt_u64(out: &mut Vec<u8>, value: Option<u64>) {
    if let Some(number) = value {
        put_u64(out, number);
    } else {
        out.push(0);
    }
}

fn has_non_empty_attrs(source: AttrSource<'_>) -> bool {
    match source {
        AttrSource::None => false,
        AttrSource::Map(attrs) => !attrs.is_empty(),
        AttrSource::Wire(bytes) => !wire::map_is_empty(bytes),
    }
}

fn has_non_empty_state_meta(source: StateMetaSource<'_>) -> bool {
    match source {
        StateMetaSource::None => false,
        StateMetaSource::Map(sm) => !sm.is_empty(),
        StateMetaSource::Wire(bytes) => !wire::map_is_empty(bytes),
    }
}

fn lookup_attr<'a>(source: AttrSource<'a>, name: &str) -> Option<ValRef<'a>> {
    match source {
        AttrSource::None => None,
        AttrSource::Map(attrs) => attrs.get(name).map(ValRef::Term),
        AttrSource::Wire(bytes) => wire::map_get(bytes, name.as_bytes()).map(ValRef::Wire),
    }
}

fn lookup_state_meta<'a>(
    source: StateMetaSource<'a>,
    state: &str,
    name: &str,
) -> Option<ValRef<'a>> {
    match source {
        StateMetaSource::None => None,
        StateMetaSource::Map(sm) => sm.get(state)?.get(name).map(ValRef::Term),
        StateMetaSource::Wire(bytes) => {
            wire::state_meta_get(bytes, state.as_bytes(), name.as_bytes()).map(ValRef::Wire)
        }
    }
}

fn encode_attrs(encoding: &AttrEncoding<'_>, out: &mut Vec<u8>) -> Option<()> {
    match encoding {
        AttrEncoding::None | AttrEncoding::Full(AttrSource::None) => None,
        AttrEncoding::Full(AttrSource::Map(attrs)) => meta::encode_attributes_into(attrs, out),
        AttrEncoding::Full(AttrSource::Wire(bytes)) => {
            out.extend_from_slice(bytes);
            Some(())
        }
        AttrEncoding::Subset(entries) => {
            out.push(6);
            out.extend_from_slice(&u32::try_from(entries.len()).ok()?.to_be_bytes());
            for (name, val) in entries {
                put_len_bytes(out, name.as_bytes())?;
                val.encode(out)?;
            }
            Some(())
        }
    }
}

fn encode_state_meta(encoding: &StateMetaEncoding<'_>, out: &mut Vec<u8>) -> Option<()> {
    match encoding {
        StateMetaEncoding::None | StateMetaEncoding::Full(StateMetaSource::None) => None,
        StateMetaEncoding::Full(StateMetaSource::Map(sm)) => meta::encode_state_meta_into(sm, out),
        StateMetaEncoding::Full(StateMetaSource::Wire(bytes)) => {
            out.extend_from_slice(bytes);
            Some(())
        }
        StateMetaEncoding::Subset(entries) => {
            let state_count = entries.chunk_by(|a, b| a.0 == b.0).count();
            out.push(6);
            out.extend_from_slice(&u32::try_from(state_count).ok()?.to_be_bytes());
            for group in entries.chunk_by(|a, b| a.0 == b.0) {
                let state = group.first()?.0;
                put_len_bytes(out, state.as_bytes())?;
                out.push(6);
                out.extend_from_slice(&u32::try_from(group.len()).ok()?.to_be_bytes());
                for &(_, name, val) in group {
                    put_len_bytes(out, name.as_bytes())?;
                    val.encode(out)?;
                }
            }
            Some(())
        }
    }
}

fn encode_bit_value(
    bit: u8,
    row: &RowRef<'_>,
    attrs: &AttrEncoding<'_>,
    state_meta: &StateMetaEncoding<'_>,
    out: &mut Vec<u8>,
) -> Option<()> {
    match bit {
        0 => put_bin(out, row.id)?,
        1 => put_bin(out, row.flow_type)?,
        2 => put_bin(out, row.state)?,
        3 => put_u64(out, row.version),
        4 => put_i64(out, i64::from(row.priority)),
        5 => put_bin(out, row.partition_key)?,
        6 => put_u64(out, row.created_at_ms),
        7 => put_u64(out, row.updated_at_ms),
        8 => put_opt_u64(out, row.next_run_at_ms),
        9 => put_u64(out, row.lease_deadline_ms),
        10 => put_u64(out, row.attempts),
        11 => put_opt_bin(out, row.run_state)?,
        12 => match row.max_active_ms? {
            MaxActive::Ms(ms) => put_u64(out, ms),
            MaxActive::Infinity => put_bin(out, b"infinity")?,
        },
        13 => put_opt_bin(out, row.parent_flow_id)?,
        14 => put_bin(out, row.root_flow_id.unwrap_or(row.id))?,
        15 => put_opt_bin(out, row.correlation_id)?,
        16 => encode_attrs(attrs, out)?,
        17 => encode_state_meta(state_meta, out)?,
        _ => return None,
    }
    Some(())
}

fn emit_masked_row(
    format: WireFormat,
    bitmap: u32,
    row: &RowRef<'_>,
    attrs: &AttrEncoding<'_>,
    state_meta: &StateMetaEncoding<'_>,
    out: &mut Vec<u8>,
) -> Option<()> {
    match format {
        WireFormat::Compact => {
            out.extend_from_slice(&bitmap.to_be_bytes());
            let mut rem = bitmap;
            while rem != 0 {
                let bit = u8::try_from(rem.trailing_zeros()).ok()?;
                encode_bit_value(bit, row, attrs, state_meta, out)?;
                rem &= rem.wrapping_sub(1);
            }
            Some(())
        }
        WireFormat::Typed => {
            out.push(6);
            out.extend_from_slice(&bitmap.count_ones().to_be_bytes());
            for (bit, key) in TYPED_ORDER {
                if bitmap & (1_u32 << bit) != 0 {
                    put_len_bytes(out, key)?;
                    encode_bit_value(bit, row, attrs, state_meta, out)?;
                }
            }
            Some(())
        }
    }
}

fn field_bit(field: &Field, row: &RowRef<'_>) -> u32 {
    match field {
        Field::RunId => 1 << 0,
        Field::Type => 1 << 1,
        Field::State => 1 << 2,
        Field::Version => 1 << 3,
        Field::Priority => 1 << 4,
        Field::PartitionKey => 1 << 5,
        Field::CreatedAtMs => 1 << 6,
        Field::UpdatedAtMs => 1 << 7,
        Field::NextRunAtMs => 1 << 8,
        Field::LeaseDeadlineMs => 1 << 9,
        Field::Attempts => 1 << 10,
        Field::RunState => 1 << 11,
        Field::MaxActiveMs if row.max_active_ms.is_some() => BIT_MAX_ACTIVE_MS,
        Field::ParentFlowId => 1 << 13,
        Field::RootFlowId => 1 << 14,
        Field::CorrelationId => 1 << 15,
        Field::MaxActiveMs | Field::EventId | Field::Attribute(_) | Field::StateMeta(..) => 0,
    }
}

fn prepare_projected<'a>(
    row: &'a RowRef<'a>,
    selectors: &'a [Selector],
) -> (u32, AttrEncoding<'a>, StateMetaEncoding<'a>) {
    let mut bitmap = 0_u32;
    let mut want_all_attrs = false;
    let mut want_all_sm = false;
    let mut attr_items: Vec<(&'a str, ValRef<'a>)> = Vec::new();
    let mut sm_items: Vec<(&'a str, &'a str, ValRef<'a>)> = Vec::new();
    for selector in selectors {
        match selector {
            Selector::Field(Field::Attribute(name)) => {
                if !want_all_attrs && let Some(val) = lookup_attr(row.attributes, name) {
                    attr_items.push((name.as_str(), val));
                }
            }
            Selector::Field(Field::StateMeta(state, name)) => {
                if !want_all_sm && let Some(val) = lookup_state_meta(row.state_meta, state, name) {
                    sm_items.push((state.as_str(), name.as_str(), val));
                }
            }
            Selector::Field(field) => bitmap |= field_bit(field, row),
            Selector::Attributes => want_all_attrs = true,
            Selector::StateMeta => want_all_sm = true,
            Selector::EventId | Selector::Fields | Selector::EventField(_) => {}
        }
    }
    let attrs = if want_all_attrs {
        if has_non_empty_attrs(row.attributes) {
            bitmap |= BIT_ATTRIBUTES;
            AttrEncoding::Full(row.attributes)
        } else {
            AttrEncoding::None
        }
    } else if !attr_items.is_empty() {
        attr_items.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
        attr_items.dedup_by(|a, b| a.0 == b.0);
        bitmap |= BIT_ATTRIBUTES;
        AttrEncoding::Subset(attr_items)
    } else {
        AttrEncoding::None
    };
    let state_meta = if want_all_sm {
        if has_non_empty_state_meta(row.state_meta) {
            bitmap |= BIT_STATE_META;
            StateMetaEncoding::Full(row.state_meta)
        } else {
            StateMetaEncoding::None
        }
    } else if !sm_items.is_empty() {
        sm_items.sort_by(|a, b| {
            a.0.as_bytes()
                .cmp(b.0.as_bytes())
                .then_with(|| a.1.as_bytes().cmp(b.1.as_bytes()))
        });
        sm_items.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1);
        bitmap |= BIT_STATE_META;
        StateMetaEncoding::Subset(sm_items)
    } else {
        StateMetaEncoding::None
    };
    (bitmap, attrs, state_meta)
}

/// Encodes one [`RowRef`] directly into `out` in `format` (`Compact` bitmap
/// record or `Typed` FSNP map) without constructing intermediate `Term` trees.
pub fn encode_row_into(
    format: WireFormat,
    row: &RowRef<'_>,
    projection: Option<&[Selector]>,
    out: &mut Vec<u8>,
) -> Option<()> {
    let Some(selectors) = projection else {
        let mut bitmap = FULL_ALWAYS_MASK;
        if row.max_active_ms.is_some() {
            bitmap |= BIT_MAX_ACTIVE_MS;
        }
        let attrs = if has_non_empty_attrs(row.attributes) {
            bitmap |= BIT_ATTRIBUTES;
            AttrEncoding::Full(row.attributes)
        } else {
            AttrEncoding::None
        };
        let state_meta = if has_non_empty_state_meta(row.state_meta) {
            bitmap |= BIT_STATE_META;
            StateMetaEncoding::Full(row.state_meta)
        } else {
            StateMetaEncoding::None
        };
        return emit_masked_row(format, bitmap, row, &attrs, &state_meta, out);
    };
    let (bitmap, attrs, state_meta) = prepare_projected(row, selectors);
    emit_masked_row(format, bitmap, row, &attrs, &state_meta, out)
}
