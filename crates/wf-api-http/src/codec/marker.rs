//! The `ferricstore-json-v1` markers read back (ADR-038), as
//! `ferricstore-http`'s `BinaryEnvelope` reads them: an object whose one
//! key is `$ferricstore_bytes` is the binary its base64 text holds, an
//! object whose one key is `$ferricstore_map` is the map of its `[key,
//! value]` pairs, in the order given, and any other object is a map by its
//! text keys. A term's map has binary keys, so a marked map's keys are
//! strings or marked binaries.

#[cfg(test)]
mod tests;

use wf_application::commands::flow::Term;

use super::base64;

/// The key of a marked binary.
pub(crate) const BYTES: &[u8] = b"$ferricstore_bytes";
/// The key of a marked map.
pub(crate) const MAP: &[u8] = b"$ferricstore_map";

/// One `[key, value]` pair of a marked map.
fn pair(item: Term) -> Option<(Vec<u8>, Term)> {
    let Term::List(pair) = item else {
        return None;
    };
    let [key, value] = <[Term; 2]>::try_from(pair).ok()?;
    let Term::Bin(key) = unwrap(key)? else {
        return None;
    };
    Some((key, unwrap(value)?))
}

/// What the marker `name` holds, given its value.
fn marked(name: &[u8], value: Term) -> Option<Term> {
    match (name, value) {
        (BYTES, Term::Bin(text)) => base64::decode(&text).map(Term::Bin),
        (MAP, Term::List(pairs)) => pairs
            .into_iter()
            .map(pair)
            .collect::<Option<_>>()
            .map(Term::Map),
        _ => None,
    }
}

/// `value` with every marker read; `None` for a malformed one.
pub(crate) fn unwrap(value: Term) -> Option<Term> {
    match value {
        Term::List(items) => items
            .into_iter()
            .map(unwrap)
            .collect::<Option<_>>()
            .map(Term::List),
        Term::Map(mut entries) => {
            if let [(name, _)] = entries.as_slice()
                && (name == BYTES || name == MAP)
            {
                let (name, value) = entries.pop()?;
                return marked(&name, value);
            }
            entries
                .into_iter()
                .map(|(key, value)| Some((key, unwrap(value)?)))
                .collect::<Option<_>>()
                .map(Term::Map)
        }
        scalar => Some(scalar),
    }
}
