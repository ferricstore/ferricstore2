//! Scalar encoding/decoding and `FLOW.QUERY` candidate narrowing backed by
//! [`super::AttrIndex`].

use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::query::field::Field;
use wf_application::commands::flow::query::fql::{Literal, Predicate, Value};
use wf_application::commands::flow::term::Term;

use super::super::ShardState;
use super::super::catalog::Members;

const TAG_BIN: u8 = 1;
const TAG_INT: u8 = 2;
const TAG_BOOL: u8 = 3;
const TAG_FLOAT: u8 = 4;
const TAG_NIL: u8 = 5;

/// Stack-allocated encoded attribute scalar (1 tag byte + up to 256-byte
/// attribute value), avoiding per-write heap allocation on `AttrIndex` inserts.
pub(super) struct ScalarBuf {
    bytes: [u8; 257],
    len: usize,
}

impl ScalarBuf {
    pub(super) fn as_slice(&self) -> &[u8] {
        self.bytes.get(..self.len).unwrap_or_default()
    }
}

/// A bound equality or `IN` predicate on `Field::Attribute(name)` encoded into
/// deduplicated canonical posting value bytes.
pub(super) struct AttrFilter<'a> {
    pub(super) name: &'a str,
    pub(super) values: Vec<Vec<u8>>,
}

fn encode_bin(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len().saturating_add(1));
    out.push(TAG_BIN);
    out.extend_from_slice(bytes);
    out
}

fn encode_int(n: i64) -> Vec<u8> {
    let mut out = Vec::with_capacity(9);
    out.push(TAG_INT);
    out.extend_from_slice(&n.to_be_bytes());
    out
}

fn encode_float(val: f64) -> Option<Vec<u8>> {
    if val.is_nan() {
        return None;
    }
    let normalized = if val == 0.0 { 0.0_f64 } else { val };
    let mut out = Vec::with_capacity(9);
    out.push(TAG_FLOAT);
    out.extend_from_slice(&normalized.to_bits().to_be_bytes());
    Some(out)
}

/// Encodes any scalar attribute [`Term`] (including `Term::Nil`) into a heap
/// `Vec<u8>`.
pub(super) fn encode_term_scalar(term: &Term) -> Option<Vec<u8>> {
    match term {
        Term::Bin(bytes) => Some(encode_bin(bytes)),
        Term::Int(n) => Some(encode_int(*n)),
        Term::Bool(flag) => Some(vec![TAG_BOOL, u8::from(*flag)]),
        Term::Float(val) => encode_float(*val),
        Term::Nil => Some(vec![TAG_NIL]),
        Term::List(_) | Term::Map(_) => None,
    }
}

/// Zero-allocation stack encoder for any scalar attribute [`Term`] whose binary
/// length fits in 256 bytes (`MAX_VALUE_BYTES`).
pub(super) fn encode_term_scalar_stack(term: &Term) -> Option<ScalarBuf> {
    let mut buf = ScalarBuf {
        bytes: [0_u8; 257],
        len: 0,
    };
    match term {
        Term::Bin(bytes) => {
            let end = bytes.len().checked_add(1)?;
            if end > buf.bytes.len() {
                return None;
            }
            buf.bytes[0] = TAG_BIN;
            buf.bytes.get_mut(1..end)?.copy_from_slice(bytes);
            buf.len = end;
        }
        Term::Int(n) => {
            buf.bytes[0] = TAG_INT;
            buf.bytes.get_mut(1..9)?.copy_from_slice(&n.to_be_bytes());
            buf.len = 9;
        }
        Term::Bool(flag) => {
            buf.bytes[0] = TAG_BOOL;
            buf.bytes[1] = u8::from(*flag);
            buf.len = 2;
        }
        Term::Float(val) => {
            if val.is_nan() {
                return None;
            }
            let normalized = if *val == 0.0 { 0.0_f64 } else { *val };
            buf.bytes[0] = TAG_FLOAT;
            buf.bytes
                .get_mut(1..9)?
                .copy_from_slice(&normalized.to_bits().to_be_bytes());
            buf.len = 9;
        }
        Term::Nil => {
            buf.bytes[0] = TAG_NIL;
            buf.len = 1;
        }
        Term::List(_) | Term::Map(_) => return None,
    }
    Some(buf)
}

/// Decodes canonical posting value bytes back into their [`Term`] scalar.
pub(super) fn decode_scalar_term(bytes: &[u8]) -> Option<Term> {
    let (&tag, rest) = bytes.split_first()?;
    match tag {
        TAG_BIN => Some(Term::Bin(rest.to_vec())),
        TAG_INT => {
            let raw: [u8; 8] = rest.try_into().ok()?;
            Some(Term::Int(i64::from_be_bytes(raw)))
        }
        TAG_BOOL => match rest {
            [0] => Some(Term::Bool(false)),
            [1] => Some(Term::Bool(true)),
            _ => None,
        },
        TAG_FLOAT => {
            let raw: [u8; 8] = rest.try_into().ok()?;
            Some(Term::Float(f64::from_bits(u64::from_be_bytes(raw))))
        }
        TAG_NIL if rest.is_empty() => Some(Term::Nil),
        _ => None,
    }
}

pub(super) fn encode_literal_scalar(lit: &Literal) -> Option<Vec<u8>> {
    match lit {
        Literal::Keyword(bytes) => Some(encode_bin(bytes)),
        Literal::Integer(n) => Some(encode_int(*n)),
        Literal::Boolean(flag) => Some(vec![TAG_BOOL, u8::from(*flag)]),
        Literal::Float(val) => encode_float(*val),
    }
}

pub(super) fn is_catalog_predicate(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::Eq(
            Field::PartitionKey | Field::Type | Field::State,
            Value::Literal(Literal::Keyword(_)),
        ) => true,
        Predicate::In(Field::Type | Field::State, values) => values
            .iter()
            .all(|value| matches!(value, Value::Literal(Literal::Keyword(_)))),
        _ => false,
    }
}

/// Extracts an `Eq` or `In` attribute filter with deduplicated canonical scalar
/// values. Returns `None` for non-attribute predicates or non-literal values.
pub(super) fn extract_attr_filter(predicate: &Predicate) -> Option<AttrFilter<'_>> {
    match predicate {
        Predicate::Eq(Field::Attribute(name), Value::Literal(lit)) => {
            let values = encode_literal_scalar(lit).into_iter().collect();
            Some(AttrFilter {
                name: name.as_str(),
                values,
            })
        }
        Predicate::In(Field::Attribute(name), raw_values) => {
            let mut values: Vec<Vec<u8>> = Vec::with_capacity(raw_values.len());
            for raw in raw_values {
                let Value::Literal(lit) = raw else {
                    return None;
                };
                if let Some(encoded) = encode_literal_scalar(lit)
                    && !values.contains(&encoded)
                {
                    values.push(encoded);
                }
            }
            Some(AttrFilter {
                name: name.as_str(),
                values,
            })
        }
        _ => None,
    }
}

impl ShardState {
    pub(super) fn candidate_type_ids(&self, query: &Query, target_part: u32) -> Vec<u32> {
        if let Some(wanted_types) = query.only(&Field::Type) {
            return wanted_types
                .into_iter()
                .filter_map(|flow_type| self.names.lookup(flow_type))
                .collect();
        }
        let mut type_ids: Vec<u32> = Vec::new();
        for &(type_id, _) in self.catalog.part_buckets(target_part) {
            if !type_ids.contains(&type_id) {
                type_ids.push(type_id);
            }
        }
        type_ids
    }

    pub(super) fn push_type_sets<'a>(
        &'a self,
        (type_id, target_part, attr_id): (u32, u32, u32),
        state_ids: Option<&[u32]>,
        val_wire: &[u8],
        out: &mut Vec<&'a Members>,
    ) {
        if let Some(ids) = state_ids {
            out.extend(ids.iter().filter_map(|&state_id| {
                self.attr_index
                    .get((type_id, state_id, target_part, attr_id), val_wire)
                    .filter(|m| !m.is_empty())
            }));
            return;
        }
        for &(state_id, part_id) in self.attr_index.value_buckets(type_id, attr_id, val_wire) {
            if part_id != target_part {
                continue;
            }
            if let Some(members) = self
                .attr_index
                .get((type_id, state_id, target_part, attr_id), val_wire)
                .filter(|m| !m.is_empty())
            {
                out.push(members);
            }
        }
    }

    pub(super) fn indexed_sets_for(
        &self,
        query: &Query,
        target_part: u32,
        attr_name: &str,
        val_wire: &[u8],
    ) -> Option<Vec<&Members>> {
        if self.attr_index.is_disabled() {
            return None;
        }
        let type_ids = self.candidate_type_ids(query, target_part);
        if type_ids.is_empty() {
            return Some(Vec::new());
        }
        if !type_ids
            .iter()
            .all(|&type_id| self.attr_index.is_complete(type_id, attr_name))
        {
            return None;
        }
        let Some(attr_id) = self.attr_index.attr_id(attr_name) else {
            return Some(Vec::new());
        };
        let state_ids: Option<Vec<u32>> = query.only(&Field::State).map(|states| {
            states
                .into_iter()
                .filter_map(|state| self.names.lookup(state))
                .collect()
        });
        let mut sets: Vec<&Members> = Vec::new();
        for type_id in type_ids {
            self.push_type_sets(
                (type_id, target_part, attr_id),
                state_ids.as_deref(),
                val_wire,
                &mut sets,
            );
        }
        Some(sets)
    }
}
