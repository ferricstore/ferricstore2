//! Zero-allocation lookup and predicate evaluation over wire-encoded
//! [`Term`](super::super::super::term::Term) bytes stored inside cold Flow
//! images (`meta::encode`).

use std::cmp::Ordering;

use super::super::super::term::Term;
use super::super::fql::{Literal, Predicate, Value};

const MAX_DEPTH: usize = 32;

fn read_u32(bytes: &[u8]) -> Option<(usize, &[u8])> {
    let (head, rest) = bytes.split_first_chunk::<4>()?;
    let len = usize::try_from(u32::from_be_bytes(*head)).ok()?;
    Some((len, rest))
}

fn read_bin(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let (len, rest) = read_u32(bytes)?;
    rest.split_at_checked(len)
}

/// Splits one wire-encoded `Term` off the front of `bytes`, returning
/// `(term_slice, rest)` with zero heap allocations.
#[must_use]
pub fn split_wire_term(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let rest = skip_wire_term(bytes, MAX_DEPTH)?;
    let used = bytes.len().checked_sub(rest.len())?;
    bytes.split_at_checked(used)
}

fn skip_wire_term(bytes: &[u8], depth: usize) -> Option<&[u8]> {
    let depth = depth.checked_sub(1)?;
    let (&tag, rest) = bytes.split_first()?;
    match tag {
        0..=2 => Some(rest),
        3 | 7 => rest.get(8..),
        4 => read_bin(rest).map(|(_, after)| after),
        5 => {
            let (count, mut tail) = read_u32(rest)?;
            for _ in 0..count {
                tail = skip_wire_term(tail, depth)?;
            }
            Some(tail)
        }
        6 => {
            let (count, mut tail) = read_u32(rest)?;
            for _ in 0..count {
                let (_, after_key) = read_bin(tail)?;
                tail = skip_wire_term(after_key, depth)?;
            }
            Some(tail)
        }
        _ => None,
    }
}

/// Whether a wire-encoded `Term::Map` has zero entries.
pub(super) fn map_is_empty(wire_map: &[u8]) -> bool {
    let Some((&6, rest)) = wire_map.split_first() else {
        return true;
    };
    read_u32(rest).is_none_or(|(count, _)| count == 0)
}

/// Looks up `target_key` inside a wire-encoded `Term::Map`, returning the raw
/// wire bytes of its value with zero allocations.
pub(super) fn map_get<'a>(wire_map: &'a [u8], target_key: &[u8]) -> Option<&'a [u8]> {
    let (&6, rest) = wire_map.split_first()? else {
        return None;
    };
    let (count, mut tail) = read_u32(rest)?;
    for _ in 0..count {
        let (key, after_key) = read_bin(tail)?;
        if key == target_key {
            let (val_slice, _) = split_wire_term(after_key)?;
            return Some(val_slice);
        }
        tail = skip_wire_term(after_key, MAX_DEPTH)?;
    }
    None
}

/// Looks up `(state, name)` inside a wire-encoded nested `state_meta` map.
pub(super) fn state_meta_get<'a>(
    wire_state_meta: &'a [u8],
    state: &[u8],
    name: &[u8],
) -> Option<&'a [u8]> {
    let inner = map_get(wire_state_meta, state)?;
    map_get(inner, name)
}

/// Decodes a wire-encoded `Term` slice when a winning row needs materialization.
pub(super) fn decode(bytes: &[u8]) -> Option<Term> {
    let (term, rest) = Term::decode(bytes)?;
    rest.is_empty().then_some(term)
}

fn wire_same_scalar(scalar: &[u8], expected: &Literal) -> bool {
    let Some((&tag, rest)) = scalar.split_first() else {
        return false;
    };
    match (tag, expected) {
        (4, Literal::Keyword(want)) => read_bin(rest)
            .is_some_and(|(actual, tail)| tail.is_empty() && actual == want.as_slice()),
        (3, Literal::Integer(want)) => rest
            .split_first_chunk::<8>()
            .is_some_and(|(raw, tail)| tail.is_empty() && i64::from_be_bytes(*raw) == *want),
        (7, Literal::Float(want)) => rest.split_first_chunk::<8>().is_some_and(|(raw, tail)| {
            tail.is_empty()
                && f64::from_bits(u64::from_be_bytes(*raw)).partial_cmp(want)
                    == Some(Ordering::Equal)
        }),
        (1, Literal::Boolean(true)) | (2, Literal::Boolean(false)) => rest.is_empty(),
        _ => false,
    }
}

fn wire_cmp_scalar(scalar: &[u8], bound: &Literal) -> Option<Ordering> {
    let (&tag, rest) = scalar.split_first()?;
    match (tag, bound) {
        (4, Literal::Keyword(want)) => {
            let (actual, tail) = read_bin(rest)?;
            tail.is_empty().then(|| actual.cmp(want.as_slice()))
        }
        (3, Literal::Integer(want)) => {
            let (raw, tail) = rest.split_first_chunk::<8>()?;
            tail.is_empty().then(|| i64::from_be_bytes(*raw).cmp(want))
        }
        (7, Literal::Float(want)) => {
            let (raw, tail) = rest.split_first_chunk::<8>()?;
            if !tail.is_empty() {
                return None;
            }
            f64::from_bits(u64::from_be_bytes(*raw)).partial_cmp(want)
        }
        (1, Literal::Boolean(want)) => rest.is_empty().then(|| true.cmp(want)),
        (2, Literal::Boolean(want)) => rest.is_empty().then(|| false.cmp(want)),
        _ => None,
    }
}

fn wire_within_scalar(scalar: &[u8], lower: &Literal, upper: &Literal, inclusive: bool) -> bool {
    let above = wire_cmp_scalar(scalar, lower).is_some_and(Ordering::is_ge);
    let below =
        wire_cmp_scalar(scalar, upper).is_some_and(|ord| ord.is_lt() || (inclusive && ord.is_eq()));
    above && below
}

fn any_wire_item(value: &[u8], mut test: impl FnMut(&[u8]) -> bool) -> bool {
    if let Some((&5, rest)) = value.split_first() {
        let Some((count, mut tail)) = read_u32(rest) else {
            return false;
        };
        for _ in 0..count {
            let Some((item, next)) = split_wire_term(tail) else {
                return false;
            };
            if test(item) {
                return true;
            }
            tail = next;
        }
        return false;
    }
    test(value)
}

fn literal_of(value: &Value) -> Option<&Literal> {
    match value {
        Value::Literal(literal) => Some(literal),
        Value::Parameter(..) => None,
    }
}

/// Evaluates `predicate` against an optional wire-encoded `Term` value
/// (`None` when the key is missing from the map) with zero allocations.
pub(super) fn matches_wire(fetched: Option<&[u8]>, predicate: &Predicate) -> bool {
    match predicate {
        Predicate::IsNull(_) => fetched == Some(&[0]),
        Predicate::IsMissing(_) => fetched.is_none(),
        Predicate::Eq(_, value) => {
            fetched
                .zip(literal_of(value))
                .is_some_and(|(actual, expected)| {
                    any_wire_item(actual, |item| wire_same_scalar(item, expected))
                })
        }
        Predicate::In(_, values) => fetched.is_some_and(|actual| {
            any_wire_item(actual, |item| {
                values
                    .iter()
                    .filter_map(literal_of)
                    .any(|expected| wire_same_scalar(item, expected))
            })
        }),
        Predicate::Range(_, lower, upper) | Predicate::TimeWindow(_, lower, upper) => {
            let inclusive = matches!(predicate, Predicate::Range(..));
            match (fetched, literal_of(lower), literal_of(upper)) {
                (Some(actual), Some(lo), Some(hi)) => {
                    any_wire_item(actual, |item| wire_within_scalar(item, lo, hi, inclusive))
                }
                _ => false,
            }
        }
    }
}
