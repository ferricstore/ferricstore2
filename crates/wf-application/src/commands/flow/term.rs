//! Elixir-shaped values exchanged with transports (ADR-014).
//!
//! A request's options arrive as a map of these values and every reply is one.
//! They mirror the terms the Elixir server decodes from and encodes to its
//! typed wire values: nil, booleans, 64-bit integers, floats, binaries, lists
//! and maps with binary keys in insertion order.

/// One value.
#[derive(Clone, Debug, PartialEq)]
pub enum Term {
    /// Elixir `nil`.
    Nil,
    /// A boolean.
    Bool(bool),
    /// A signed integer.
    Int(i64),
    /// A float.
    Float(f64),
    /// A binary.
    Bin(Vec<u8>),
    /// A list.
    List(Vec<Term>),
    /// A map with binary keys, in insertion order.
    Map(Vec<(Vec<u8>, Term)>),
}

impl Term {
    /// A binary from text.
    #[must_use]
    pub fn text(value: &str) -> Self {
        Self::Bin(value.as_bytes().to_vec())
    }

    /// A binary, or nil when absent.
    #[must_use]
    pub fn optional_bin(value: Option<&[u8]>) -> Self {
        value.map_or(Self::Nil, |bytes| Self::Bin(bytes.to_vec()))
    }

    /// An integer, or nil when absent; values above `i64::MAX` saturate.
    #[must_use]
    pub fn optional_int(value: Option<u64>) -> Self {
        value.map_or(Self::Nil, Self::int)
    }

    /// An integer; values above `i64::MAX` saturate.
    #[must_use]
    pub fn int(value: u64) -> Self {
        Self::Int(i64::try_from(value).unwrap_or(i64::MAX))
    }

    /// The value under `key` when this is a map.
    #[must_use]
    pub fn get(&self, key: &[u8]) -> Option<&Self> {
        match self {
            Self::Map(entries) => entries
                .iter()
                .find(|(name, _)| name.as_slice() == key)
                .map(|(_, value)| value),
            _ => None,
        }
    }
}

/// Builds a map term from static keys.
#[must_use]
pub fn map(entries: Vec<(&str, Term)>) -> Term {
    Term::Map(
        entries
            .into_iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value))
            .collect(),
    )
}

/// Deepest nesting [`Term::decode`] accepts.
const MAX_DEPTH: usize = 32;
/// Cap on upfront per-container `Vec::with_capacity` during [`Term::decode`]
/// so deeply nested malformed frames cannot amplify pre-allocation.
const MAX_DECODE_PREALLOC: usize = 1_024;

impl Term {
    /// Approximate byte footprint of this value, used to bound memory
    /// amplification when shared options are cloned across batch items.
    #[must_use]
    pub fn approx_bytes(&self) -> usize {
        match self {
            Self::Nil | Self::Bool(_) => 1,
            Self::Int(_) | Self::Float(_) => 8,
            Self::Bin(bytes) => bytes.len(),
            Self::List(items) => items.iter().fold(8_usize, |total, item| {
                total.saturating_add(item.approx_bytes()).saturating_add(8)
            }),
            Self::Map(entries) => entries.iter().fold(8_usize, |total, (key, value)| {
                total
                    .saturating_add(key.len())
                    .saturating_add(value.approx_bytes())
                    .saturating_add(8)
            }),
        }
    }

    /// Exact byte length [`Self::encode`] appends.
    #[must_use]
    pub fn encoded_len(&self) -> usize {
        match self {
            Self::Nil | Self::Bool(_) => 1,
            Self::Int(_) | Self::Float(_) => 9,
            Self::Bin(bytes) => 5_usize.saturating_add(bytes.len()),
            Self::List(items) => items.iter().fold(5_usize, |total, item| {
                total.saturating_add(item.encoded_len())
            }),
            Self::Map(entries) => entries.iter().fold(5_usize, |total, (key, value)| {
                total
                    .saturating_add(4)
                    .saturating_add(key.len())
                    .saturating_add(value.encoded_len())
            }),
        }
    }

    /// Appends the binary form: a tag byte (`0` nil, `1` true, `2` false,
    /// `3` integer, `4` binary, `5` list, `6` map, `7` float), then
    /// big-endian fields, with `u32` lengths and counts. `None` when a length
    /// does not fit.
    pub fn encode(&self, out: &mut Vec<u8>) -> Option<()> {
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
                put_bin(out, bytes)?;
            }
            Self::List(items) => {
                out.push(5);
                out.extend_from_slice(&u32::try_from(items.len()).ok()?.to_be_bytes());
                for item in items {
                    item.encode(out)?;
                }
            }
            Self::Map(entries) => {
                out.push(6);
                out.extend_from_slice(&u32::try_from(entries.len()).ok()?.to_be_bytes());
                for (key, value) in entries {
                    put_bin(out, key)?;
                    value.encode(out)?;
                }
            }
            Self::Float(value) => {
                out.push(7);
                out.extend_from_slice(&value.to_bits().to_be_bytes());
            }
        }
        Some(())
    }

    /// Decodes one value from the front of `bytes`; returns it and the rest.
    #[must_use]
    pub fn decode(bytes: &[u8]) -> Option<(Self, &[u8])> {
        decode(bytes, MAX_DEPTH)
    }

    /// Validates that `bytes` is exactly one well-formed encoded [`Term`]
    /// without allocating.
    #[must_use]
    pub fn validate_wire(bytes: &[u8]) -> bool {
        skip(bytes, MAX_DEPTH).is_some_and(<[u8]>::is_empty)
    }
}

fn put_bin(out: &mut Vec<u8>, bytes: &[u8]) -> Option<()> {
    out.extend_from_slice(&u32::try_from(bytes.len()).ok()?.to_be_bytes());
    out.extend_from_slice(bytes);
    Some(())
}

fn take(bytes: &[u8], length: usize) -> Option<(&[u8], &[u8])> {
    bytes.split_at_checked(length)
}

fn take_u32(bytes: &[u8]) -> Option<(usize, &[u8])> {
    let (head, rest) = take(bytes, 4)?;
    let length = u32::from_be_bytes(head.try_into().ok()?);
    Some((usize::try_from(length).ok()?, rest))
}

fn take_bin(bytes: &[u8]) -> Option<(Vec<u8>, &[u8])> {
    let (length, rest) = take_u32(bytes)?;
    let (value, rest) = take(rest, length)?;
    Some((value.to_vec(), rest))
}

fn skip(bytes: &[u8], depth: usize) -> Option<&[u8]> {
    let depth = depth.checked_sub(1)?;
    let (&tag, rest) = bytes.split_first()?;
    match tag {
        0..=2 => Some(rest),
        3 | 7 => rest.get(8..),
        4 => {
            let (length, rest) = take_u32(rest)?;
            let (_, rest) = take(rest, length)?;
            Some(rest)
        }
        5 => {
            let (count, mut rest) = take_u32(rest)?;
            if count > rest.len() {
                return None;
            }
            for _ in 0..count {
                rest = skip(rest, depth)?;
            }
            Some(rest)
        }
        6 => {
            let (count, mut rest) = take_u32(rest)?;
            if count > rest.len() / 5 {
                return None;
            }
            for _ in 0..count {
                let (key_len, after_len) = take_u32(rest)?;
                let (_, after_key) = take(after_len, key_len)?;
                rest = skip(after_key, depth)?;
            }
            Some(rest)
        }
        _ => None,
    }
}

fn decode(bytes: &[u8], depth: usize) -> Option<(Term, &[u8])> {
    let depth = depth.checked_sub(1)?;
    let (&tag, rest) = bytes.split_first()?;
    match tag {
        0 => Some((Term::Nil, rest)),
        1 => Some((Term::Bool(true), rest)),
        2 => Some((Term::Bool(false), rest)),
        3 => {
            let (value, rest) = take(rest, 8)?;
            Some((Term::Int(i64::from_be_bytes(value.try_into().ok()?)), rest))
        }
        4 => take_bin(rest).map(|(value, rest)| (Term::Bin(value), rest)),
        5 => {
            let (count, mut rest) = take_u32(rest)?;
            if count > rest.len() {
                return None;
            }
            let mut items = Vec::with_capacity(count.min(MAX_DECODE_PREALLOC));
            for _ in 0..count {
                let (item, after) = decode(rest, depth)?;
                items.push(item);
                rest = after;
            }
            Some((Term::List(items), rest))
        }
        6 => {
            let (count, mut rest) = take_u32(rest)?;
            if count > rest.len() / 5 {
                return None;
            }
            let mut entries = Vec::with_capacity(count.min(MAX_DECODE_PREALLOC));
            for _ in 0..count {
                let (key, after) = take_bin(rest)?;
                let (value, after) = decode(after, depth)?;
                entries.push((key, value));
                rest = after;
            }
            Some((Term::Map(entries), rest))
        }
        7 => {
            let (value, rest) = take(rest, 8)?;
            let bits = u64::from_be_bytes(value.try_into().ok()?);
            Some((Term::Float(f64::from_bits(bits)), rest))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{Term, map};

    #[test]
    fn encoded_len_matches_encode_across_all_variants() {
        let samples = vec![
            Term::Nil,
            Term::Bool(true),
            Term::Bool(false),
            Term::Int(-42),
            Term::Float(3.5),
            Term::Bin(Vec::new()),
            Term::Bin(b"ferricstore".to_vec()),
            Term::List(Vec::new()),
            Term::Map(Vec::new()),
            map(vec![
                ("id", Term::text("run-1")),
                ("flags", Term::List(vec![Term::Bool(true), Term::Nil])),
                (
                    "nested",
                    map(vec![("score", Term::Float(1.25)), ("n", Term::Int(9))]),
                ),
            ]),
        ];
        for term in samples {
            let mut out = Vec::new();
            assert_eq!(term.encode(&mut out), Some(()));
            assert_eq!(term.encoded_len(), out.len(), "{term:?}");
            assert!(Term::validate_wire(&out), "{term:?}");
            let mut with_trail = out.clone();
            with_trail.push(0);
            assert!(!Term::validate_wire(&with_trail), "{term:?}");
            if let Some(truncated) = out.get(..out.len().saturating_sub(1)) {
                assert!(!Term::validate_wire(truncated), "{term:?}");
            }
        }
        assert!(!Term::validate_wire(&[9]));
        assert!(!Term::validate_wire(&[]));
        // Bogus huge counts exceeding remaining input are rejected immediately.
        assert_eq!(Term::decode(&[5, 0xff, 0xff, 0xff, 0xff]), None);
        assert_eq!(Term::decode(&[6, 0xff, 0xff, 0xff, 0xff]), None);
        assert!(!Term::validate_wire(&[5, 0xff, 0xff, 0xff, 0xff]));
        assert!(!Term::validate_wire(&[6, 0xff, 0xff, 0xff, 0xff]));
    }

    #[test]
    fn approx_bytes_accounts_for_nested_payloads() {
        let small = map(vec![("type", Term::text("jobs")), ("n", Term::Int(1))]);
        assert!(small.approx_bytes() > 0 && small.approx_bytes() < 128);
        let big = map(vec![("payload", Term::Bin(vec![b'a'; 8_192]))]);
        assert!(big.approx_bytes() >= 8_192);
    }
}
