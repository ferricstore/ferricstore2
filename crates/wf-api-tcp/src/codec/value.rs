//! FSNP typed values: `0` nil, `1` true, `2` false, `3` i64, `4` binary,
//! `5` array, `6` map with binary keys, `7` f64 and `8` u64. Lengths and
//! counts are big-endian `u32`.

use std::fmt;

use wf_application::commands::flow::Term;

use super::Reader;

/// Deepest accepted nesting of arrays and maps: Elixir's
/// `native_max_value_depth`.
pub(crate) const MAX_DEPTH: usize = 64;
/// Most array items plus map entries accepted in one value: Elixir's
/// `native_max_value_items`.
pub(crate) const MAX_ITEMS: usize = 100_000;
/// Smallest encoded value: a tag byte.
pub(crate) const MIN_VALUE_BYTES: usize = 1;
/// Smallest encoded map entry: a key length and a value tag.
pub(crate) const MIN_ENTRY_BYTES: usize = 5;

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Value {
    Nil,
    Bool(bool),
    Int(i64),
    Bin(Vec<u8>),
    Arr(Vec<Value>),
    Map(Vec<(Vec<u8>, Value)>),
    Float(f64),
    Unsigned(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DecodeError {
    Truncated,
    UnknownTag(u8),
    TooDeep,
    TooManyItems,
    TrailingBytes,
}

impl fmt::Display for DecodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated => formatter.write_str("truncated value"),
            Self::UnknownTag(tag) => write!(formatter, "unknown value tag {tag}"),
            Self::TooDeep => formatter.write_str("value nesting too deep"),
            Self::TooManyItems => formatter.write_str("too many collection items"),
            Self::TrailingBytes => formatter.write_str("trailing bytes after value"),
        }
    }
}

/// A length that does not fit the protocol's `u32` length field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TooLong;

impl Value {
    /// Decodes exactly one value that spans all of `bytes`.
    pub(crate) fn decode_exact(bytes: &[u8]) -> Result<Self, DecodeError> {
        let mut reader = Reader::new(bytes);
        let mut budget = MAX_ITEMS;
        let value = decode(&mut reader, MAX_DEPTH, &mut budget)?;
        if reader.is_empty() {
            Ok(value)
        } else {
            Err(DecodeError::TrailingBytes)
        }
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) -> Result<(), TooLong> {
        match self {
            Self::Nil => out.push(0),
            Self::Bool(true) => out.push(1),
            Self::Bool(false) => out.push(2),
            Self::Int(value) => {
                out.push(3);
                out.extend_from_slice(&value.to_be_bytes());
            }
            Self::Bin(bytes) => {
                out.push(4);
                put_bin(bytes, out)?;
            }
            Self::Arr(items) => {
                out.push(5);
                put_len(items.len(), out)?;
                for item in items {
                    item.encode(out)?;
                }
            }
            Self::Map(entries) => {
                out.push(6);
                put_len(entries.len(), out)?;
                for (key, value) in entries {
                    put_bin(key, out)?;
                    value.encode(out)?;
                }
            }
            Self::Float(value) => {
                out.push(7);
                out.extend_from_slice(&value.to_bits().to_be_bytes());
            }
            Self::Unsigned(value) => {
                out.push(8);
                out.extend_from_slice(&value.to_be_bytes());
            }
        }
        Ok(())
    }

    pub(crate) fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bin(bytes) => Some(bytes),
            _ => None,
        }
    }

    pub(crate) fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(value) => Some(*value),
            Self::Unsigned(value) => i64::try_from(*value).ok(),
            _ => None,
        }
    }

    pub(crate) fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(value) => Some(*value),
            _ => None,
        }
    }
}

/// Appends a `u32` length.
pub(crate) fn put_len(length: usize, out: &mut Vec<u8>) -> Result<(), TooLong> {
    let length = u32::try_from(length).map_err(|_| TooLong)?;
    out.extend_from_slice(&length.to_be_bytes());
    Ok(())
}

/// Appends a length-prefixed binary without a type tag.
pub(crate) fn put_bin(bytes: &[u8], out: &mut Vec<u8>) -> Result<(), TooLong> {
    put_len(bytes.len(), out)?;
    out.extend_from_slice(bytes);
    Ok(())
}

fn decode(reader: &mut Reader<'_>, depth: usize, budget: &mut usize) -> Result<Value, DecodeError> {
    let tag = reader.u8().ok_or(DecodeError::Truncated)?;
    Ok(match tag {
        0 => Value::Nil,
        1 => Value::Bool(true),
        2 => Value::Bool(false),
        3 => Value::Int(reader.i64().ok_or(DecodeError::Truncated)?),
        4 => Value::Bin(reader.bin().ok_or(DecodeError::Truncated)?.to_vec()),
        5 => {
            let (count, inner) = collection(reader, depth, budget, MIN_VALUE_BYTES)?;
            let mut items = Vec::with_capacity(count);
            for _ in 0..count {
                items.push(decode(reader, inner, budget)?);
            }
            Value::Arr(items)
        }
        6 => {
            let (count, inner) = collection(reader, depth, budget, MIN_ENTRY_BYTES)?;
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                let key = reader.bin().ok_or(DecodeError::Truncated)?.to_vec();
                entries.push((key, decode(reader, inner, budget)?));
            }
            Value::Map(entries)
        }
        7 => Value::Float(f64::from_bits(reader.u64().ok_or(DecodeError::Truncated)?)),
        8 => Value::Unsigned(reader.u64().ok_or(DecodeError::Truncated)?),
        other => return Err(DecodeError::UnknownTag(other)),
    })
}

/// Why a typed wire value could not be decoded directly into an application
/// [`Term`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TermDecodeError {
    Wire(DecodeError),
    UnsignedOutOfRange(u64),
}

/// Decodes one FSNP typed value spanning all of `bytes` directly into a
/// [`Term`] without building an intermediate [`Value`] tree.
pub(crate) fn decode_term_exact(bytes: &[u8]) -> Result<Term, TermDecodeError> {
    let mut reader = Reader::new(bytes);
    let mut budget = MAX_ITEMS;
    let term = decode_term(&mut reader, MAX_DEPTH, &mut budget)?;
    if reader.is_empty() {
        Ok(term)
    } else {
        Err(TermDecodeError::Wire(DecodeError::TrailingBytes))
    }
}

fn decode_term(
    reader: &mut Reader<'_>,
    depth: usize,
    budget: &mut usize,
) -> Result<Term, TermDecodeError> {
    let tag = reader
        .u8()
        .ok_or(TermDecodeError::Wire(DecodeError::Truncated))?;
    Ok(match tag {
        0 => Term::Nil,
        1 => Term::Bool(true),
        2 => Term::Bool(false),
        3 => Term::Int(
            reader
                .i64()
                .ok_or(TermDecodeError::Wire(DecodeError::Truncated))?,
        ),
        4 => Term::Bin(
            reader
                .bin()
                .ok_or(TermDecodeError::Wire(DecodeError::Truncated))?
                .to_vec(),
        ),
        5 => {
            let (count, inner) = collection(reader, depth, budget, MIN_VALUE_BYTES)
                .map_err(TermDecodeError::Wire)?;
            let mut items = Vec::with_capacity(count);
            for _ in 0..count {
                items.push(decode_term(reader, inner, budget)?);
            }
            Term::List(items)
        }
        6 => {
            let (count, inner) = collection(reader, depth, budget, MIN_ENTRY_BYTES)
                .map_err(TermDecodeError::Wire)?;
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                let key = reader
                    .bin()
                    .ok_or(TermDecodeError::Wire(DecodeError::Truncated))?
                    .to_vec();
                entries.push((key, decode_term(reader, inner, budget)?));
            }
            Term::Map(entries)
        }
        7 => Term::Float(f64::from_bits(
            reader
                .u64()
                .ok_or(TermDecodeError::Wire(DecodeError::Truncated))?,
        )),
        8 => {
            let value = reader
                .u64()
                .ok_or(TermDecodeError::Wire(DecodeError::Truncated))?;
            let signed =
                i64::try_from(value).map_err(|_| TermDecodeError::UnsignedOutOfRange(value))?;
            Term::Int(signed)
        }
        other => return Err(TermDecodeError::Wire(DecodeError::UnknownTag(other))),
    })
}

/// Reads a collection count, charging it to the item budget and checking it
/// against the remaining input. Returns the count and the nested depth limit.
pub(crate) fn collection(
    reader: &mut Reader<'_>,
    depth: usize,
    budget: &mut usize,
    min_item_bytes: usize,
) -> Result<(usize, usize), DecodeError> {
    let inner = depth.checked_sub(1).ok_or(DecodeError::TooDeep)?;
    let count = usize::try_from(reader.u32().ok_or(DecodeError::Truncated)?)
        .map_err(|_| DecodeError::TooManyItems)?;
    *budget = budget.checked_sub(count).ok_or(DecodeError::TooManyItems)?;
    if !reader.fits(count, min_item_bytes) {
        return Err(DecodeError::Truncated);
    }
    Ok((count, inner))
}

/// Validates and skips one FSNP typed value without allocating, returning the
/// exact borrowed byte slice it occupied.
pub(crate) fn skip_term<'a>(
    reader: &mut Reader<'a>,
    depth: usize,
    budget: &mut usize,
) -> Result<&'a [u8], TermDecodeError> {
    let start = reader.remaining();
    skip_term_body(reader, depth, budget)?;
    let len = start.len().saturating_sub(reader.remaining().len());
    start
        .get(..len)
        .ok_or(TermDecodeError::Wire(DecodeError::Truncated))
}

fn skip_term_body(
    reader: &mut Reader<'_>,
    depth: usize,
    budget: &mut usize,
) -> Result<(), TermDecodeError> {
    let tag = reader
        .u8()
        .ok_or(TermDecodeError::Wire(DecodeError::Truncated))?;
    match tag {
        0..=2 => Ok(()),
        3 | 7 => {
            let _ = reader
                .u64()
                .ok_or(TermDecodeError::Wire(DecodeError::Truncated))?;
            Ok(())
        }
        4 => {
            let _ = reader
                .bin()
                .ok_or(TermDecodeError::Wire(DecodeError::Truncated))?;
            Ok(())
        }
        5 => {
            let (count, inner) = collection(reader, depth, budget, MIN_VALUE_BYTES)
                .map_err(TermDecodeError::Wire)?;
            for _ in 0..count {
                skip_term_body(reader, inner, budget)?;
            }
            Ok(())
        }
        6 => {
            let (count, inner) = collection(reader, depth, budget, MIN_ENTRY_BYTES)
                .map_err(TermDecodeError::Wire)?;
            for _ in 0..count {
                let _ = reader
                    .bin()
                    .ok_or(TermDecodeError::Wire(DecodeError::Truncated))?;
                skip_term_body(reader, inner, budget)?;
            }
            Ok(())
        }
        8 => {
            let value = reader
                .u64()
                .ok_or(TermDecodeError::Wire(DecodeError::Truncated))?;
            if i64::try_from(value).is_err() {
                return Err(TermDecodeError::UnsignedOutOfRange(value));
            }
            Ok(())
        }
        other => Err(TermDecodeError::Wire(DecodeError::UnknownTag(other))),
    }
}
