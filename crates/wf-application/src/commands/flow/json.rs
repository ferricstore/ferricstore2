//! JSON text of a [`Term`], as Elixir's Jason writes it for history fields
//! (ADR-014): maps in key order as given, binaries as strings, nil as
//! `null`, floats in their shortest round-trip form.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::commands::queue::Partition;

mod decode;

pub use decode::decode;

use super::keys;
use super::meta::{Attributes, StateMeta};
use super::record::NamedValue;
use super::term::Term;

fn string(out: &mut String, bytes: &[u8]) {
    out.push('"');
    for character in String::from_utf8_lossy(bytes).chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            control if u32::from(control) < 0x20 => {
                // Writing to a String cannot fail.
                let _written = write!(out, "\\u{:04x}", u32::from(control));
            }
            other => out.push(other),
        }
    }
    out.push('"');
}

fn value(out: &mut String, term: &Term) {
    match term {
        Term::Nil => out.push_str("null"),
        Term::Bool(value) => out.push_str(if *value { "true" } else { "false" }),
        Term::Int(value) => {
            let _written = write!(out, "{value}");
        }
        Term::Float(value) => {
            let _written = write!(out, "{value:?}");
        }
        Term::Bin(bytes) => string(out, bytes),
        Term::List(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                value(out, item);
            }
            out.push(']');
        }
        Term::Map(entries) => {
            out.push('{');
            for (index, (key, entry)) in entries.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                string(out, key);
                out.push(':');
                value(out, entry);
            }
            out.push('}');
        }
    }
}

fn write_attrs(out: &mut String, attributes: &Attributes) {
    out.push('{');
    for (index, (key, entry)) in attributes.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        string(out, key.as_bytes());
        out.push(':');
        value(out, entry);
    }
    out.push('}');
}

/// The JSON text of `term`.
#[must_use]
pub fn encode(term: &Term) -> Vec<u8> {
    let mut out = String::new();
    value(&mut out, term);
    out.into_bytes()
}

/// Streams `attributes` directly to JSON without allocating an intermediate
/// [`Term::Map`].
#[must_use]
pub fn encode_attributes(attributes: &Attributes) -> Vec<u8> {
    let mut out = String::with_capacity(attributes.len().saturating_mul(24).saturating_add(2));
    write_attrs(&mut out, attributes);
    out.into_bytes()
}

/// Streams `state_meta` directly to JSON without allocating intermediate
/// [`Term::Map`]s.
#[must_use]
pub fn encode_state_meta(state_meta: &StateMeta) -> Vec<u8> {
    let mut out = String::with_capacity(state_meta.len().saturating_mul(32).saturating_add(2));
    out.push('{');
    for (index, (state, entries)) in state_meta.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        string(&mut out, state.as_bytes());
        out.push(':');
        write_attrs(&mut out, entries);
    }
    out.push('}');
    out.into_bytes()
}

/// Streams a Flow's owned `values` and attached `value_refs` directly into the
/// history `value_refs` JSON extra without building intermediate [`Term::Map`]s
/// or recomputing SHA-256 digests.
#[must_use]
pub fn encode_value_refs(
    values: &BTreeMap<Vec<u8>, NamedValue>,
    value_refs: &BTreeMap<Vec<u8>, Vec<u8>>,
    partition: &Partition,
    owner: &[u8],
) -> Vec<u8> {
    let cap = values
        .len()
        .saturating_mul(160)
        .saturating_add(value_refs.len().saturating_mul(96))
        .saturating_add(2);
    let mut out = String::with_capacity(cap);
    let mut ref_buf = Vec::new();
    out.push('{');
    let mut first = true;
    for (name, named) in values {
        if !first {
            out.push(',');
        }
        first = false;
        string(&mut out, name);
        out.push_str(":{\"digest\":\"");
        out.push_str(std::str::from_utf8(named.digest()).unwrap_or_default());
        out.push_str("\",\"ref\":");
        ref_buf.clear();
        keys::write_named_value_ref(&mut ref_buf, partition, owner, name, named.version);
        string(&mut out, &ref_buf);
        out.push_str(",\"version\":");
        let version = i64::try_from(named.version).unwrap_or(i64::MAX);
        let _written = write!(out, "{version}");
        out.push('}');
    }
    for (name, reference) in value_refs {
        if !first {
            out.push(',');
        }
        first = false;
        string(&mut out, name);
        out.push_str(":{\"digest\":null,\"ref\":");
        string(&mut out, reference);
        out.push_str(",\"version\":null}");
    }
    out.push('}');
    out.into_bytes()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::commands::flow::meta::{Attributes, StateMeta, attributes_term, state_meta_term};
    use crate::commands::flow::record::{NamedValue, attached};
    use crate::commands::flow::term::{Term, map};
    use crate::commands::flow::{json, keys};
    use crate::commands::queue::Partition;

    #[test]
    fn direct_json_encoders_match_term_json_byte_for_byte() {
        let mut attrs = Attributes::new();
        attrs.insert("env".to_owned(), Term::text("prod\"1"));
        attrs.insert("count".to_owned(), Term::Int(-42));
        attrs.insert("ok".to_owned(), Term::Bool(true));
        assert_eq!(
            json::encode_attributes(&attrs),
            json::encode(&attributes_term(&attrs))
        );

        let mut sm = StateMeta::new();
        sm.insert("queued".to_owned(), attrs.clone());
        sm.insert("done".to_owned(), Attributes::new());
        assert_eq!(
            json::encode_state_meta(&sm),
            json::encode(&state_meta_term(&sm))
        );

        let partition = Partition::parse(b"tenant-1");
        let owner = b"flow-99";
        let values = BTreeMap::from([
            (b"a\"b".to_vec(), NamedValue::new(1, b"hello".to_vec())),
            (b"cfg".to_vec(), NamedValue::new(7, b"world".to_vec())),
        ]);
        let value_refs = BTreeMap::from([(b"ext".to_vec(), b"f:{1}:v:s:k\"1:1".to_vec())]);
        let expected_refs: Vec<(Vec<u8>, Term)> = values
            .iter()
            .map(|(name, value)| {
                let entry = map(vec![
                    ("digest", Term::Bin(keys::digest(&value.bytes))),
                    (
                        "ref",
                        Term::Bin(keys::named_value_ref(
                            &partition,
                            owner,
                            name,
                            value.version,
                        )),
                    ),
                    ("version", Term::int(value.version)),
                ]);
                (name.clone(), entry)
            })
            .chain(
                value_refs
                    .iter()
                    .map(|(name, reference)| (name.clone(), attached(reference))),
            )
            .collect();
        assert_eq!(
            json::encode_value_refs(&values, &value_refs, &partition, owner),
            json::encode(&Term::Map(expected_refs))
        );
    }
}
