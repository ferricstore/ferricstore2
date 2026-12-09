//! Compact `MGET` and `MSET` bodies (ADR-036), as Elixir's codec reads
//! them: the tag `0x94`, a mode (`2` for `MGET`'s keys, `1` for `MSET`'s
//! pairs), a `u32` count of keys or pairs, then each key, or each key and
//! its value, with a `u32` length prefix. They become the typed map the
//! native handler reads: `keys`, or `pairs` of `[key, value]`.

#[cfg(test)]
mod tests;

use wf_application::commands::flow::Term;

use crate::codec::Reader;

use super::RequestError;

/// The compact request tag.
const TAG: u8 = 0x94;
/// Most keys or pairs in one body: Elixir's `native_max_value_items`.
const MAX_ITEMS: usize = 100_000;
/// Smallest key: its length prefix.
const MIN_KEY_BYTES: usize = 4;

enum Read {
    Invalid,
    TooMany,
}

fn read(body: &[u8], pairs: bool) -> Result<Vec<Term>, Read> {
    let (mode, per_item) = if pairs { (1, 2) } else { (2, 1) };
    let mut reader = Reader::new(body);
    if reader.u8() != Some(TAG) || reader.u8() != Some(mode) {
        return Err(Read::Invalid);
    }
    let count = usize::try_from(reader.u32().ok_or(Read::Invalid)?).map_err(|_| Read::Invalid)?;
    if count > MAX_ITEMS {
        return Err(Read::TooMany);
    }
    if !reader.fits(count, per_item * MIN_KEY_BYTES) {
        return Err(Read::Invalid);
    }
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        let mut next = || {
            reader
                .bin()
                .map(|bytes| Term::Bin(bytes.to_vec()))
                .ok_or(Read::Invalid)
        };
        items.push(if pairs {
            Term::List(vec![next()?, next()?])
        } else {
            next()?
        });
    }
    if reader.is_empty() {
        Ok(items)
    } else {
        Err(Read::Invalid)
    }
}

fn decoded(name: &str, field: &str, read: Result<Vec<Term>, Read>) -> Result<Term, RequestError> {
    match read {
        Ok(items) => Ok(Term::Map(vec![(
            field.as_bytes().to_vec(),
            Term::List(items),
        )])),
        Err(Read::TooMany) => Err(RequestError::new(
            "ERR native compact collection exceeds max items",
        )),
        Err(Read::Invalid) => Err(RequestError::new(format!(
            "ERR native compact {name} payload is invalid"
        ))),
    }
}

/// Reads a compact `MGET` or `MSET` body as its typed map.
///
/// # Errors
/// Refuses another command, a wrong tag or mode, a truncated or over-long
/// body, and more than 100,000 keys or pairs.
pub fn compact_kv(name: &str, body: &[u8]) -> Result<Term, RequestError> {
    match name {
        "MGET" => decoded(name, "keys", read(body, false)),
        "MSET" => decoded(name, "pairs", read(body, true)),
        _ => Err(RequestError::new(format!(
            "ERR native compact {name} payload is invalid"
        ))),
    }
}
