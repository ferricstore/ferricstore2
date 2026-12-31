//! JSON text of a [`Term`], as Elixir's Jason writes it for history fields
//! (ADR-014): maps in key order as given, binaries as strings, nil as
//! `null`, floats in their shortest round-trip form.

use std::io::Write as _;

use crate::commands::queue::Partition;

mod decode;
mod listed;

pub use decode::decode;
pub use listed::Listed;

use super::keys;
use super::meta::{Attributes, StateMeta};
use super::pages::Pages;
use super::record::NamedValue;
use super::term::Term;

/// Whether a character of this one byte is written as two or more.
const fn escapes(byte: u8) -> bool {
    byte < 0x20 || byte == b'"' || byte == b'\\'
}

/// How many bytes of `text` go as they are. Most texts are plain, so a step
/// of many bytes is one question.
fn plain(text: &[u8]) -> usize {
    const STEP: usize = 32;
    let (steps, _) = text.as_chunks::<STEP>();
    let clean = |step: &&[u8; STEP]| !step.iter().fold(false, |any, byte| any | escapes(*byte));
    let sure = steps.iter().take_while(clean).count().saturating_mul(STEP);
    let rest = text.get(sure..).unwrap_or_default();
    let more = rest.iter().position(|byte| escapes(*byte));
    sure.saturating_add(more.unwrap_or(rest.len()))
}

fn escaped(out: &mut Vec<u8>, mut text: &str) {
    loop {
        let (clean, rest) = text
            .split_at_checked(plain(text.as_bytes()))
            .unwrap_or((text, ""));
        out.extend_from_slice(clean.as_bytes());
        let mut rest = rest.chars();
        let Some(character) = rest.next() else {
            return;
        };
        match character {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            '\u{8}' => out.extend_from_slice(b"\\b"),
            '\u{c}' => out.extend_from_slice(b"\\f"),
            control => {
                // Writing to memory cannot fail.
                let _written = write!(out, "\\u{:04x}", u32::from(control));
            }
        }
        text = rest.as_str();
    }
}

/// Writes `bytes` as a string; what is not UTF-8 as Elixir's replacement.
fn string(out: &mut Vec<u8>, bytes: &[u8]) {
    out.push(b'"');
    for chunk in bytes.utf8_chunks() {
        escaped(out, chunk.valid());
        if !chunk.invalid().is_empty() {
            out.extend_from_slice("\u{fffd}".as_bytes());
        }
    }
    out.push(b'"');
}

fn value(out: &mut Vec<u8>, term: &Term) {
    match term {
        Term::Nil => out.extend_from_slice(b"null"),
        Term::Bool(value) => out.extend_from_slice(if *value { b"true" } else { b"false" }),
        Term::Int(value) => {
            let _written = write!(out, "{value}");
        }
        Term::Float(value) => {
            let _written = write!(out, "{value:?}");
        }
        Term::Bin(bytes) => string(out, bytes),
        Term::List(items) => {
            out.push(b'[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                value(out, item);
            }
            out.push(b']');
        }
        Term::Map(entries) => {
            out.push(b'{');
            for (index, (key, entry)) in entries.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                string(out, key);
                out.push(b':');
                value(out, entry);
            }
            out.push(b'}');
        }
    }
}

fn write_attrs(out: &mut Vec<u8>, attributes: &Attributes) {
    out.push(b'{');
    for (index, (key, entry)) in attributes.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        string(out, key.as_bytes());
        out.push(b':');
        value(out, entry);
    }
    out.push(b'}');
}

/// The JSON text of `term`.
#[must_use]
pub fn encode(term: &Term) -> Vec<u8> {
    let mut out = Vec::new();
    value(&mut out, term);
    out
}

/// Streams `attributes` directly to JSON without allocating an intermediate
/// [`Term::Map`].
#[must_use]
pub fn encode_attributes(attributes: &Attributes) -> Vec<u8> {
    let mut out = Vec::with_capacity(attributes.len().saturating_mul(24).saturating_add(2));
    write_attrs(&mut out, attributes);
    out
}

/// Streams `state_meta` directly to JSON without allocating intermediate
/// [`Term::Map`]s.
#[must_use]
pub fn encode_state_meta(state_meta: &StateMeta) -> Vec<u8> {
    let mut out = Vec::with_capacity(state_meta.len().saturating_mul(32).saturating_add(2));
    out.push(b'{');
    for (index, (state, entries)) in state_meta.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        string(&mut out, state.as_bytes());
        out.push(b':');
        write_attrs(&mut out, entries);
    }
    out.push(b'}');
    out
}

/// Streams a Flow's owned `values` and attached `value_refs` directly into the
/// history `value_refs` JSON extra without building intermediate [`Term::Map`]s
/// or recomputing SHA-256 digests.
#[must_use]
pub fn encode_value_refs(
    values: &Pages<Vec<u8>, NamedValue>,
    value_refs: &Pages<Vec<u8>, Vec<u8>>,
    partition: &Partition,
    owner: &[u8],
) -> Vec<u8> {
    let (names, _) = values.weight();
    let owner_length = owner.len().saturating_mul(2);
    let cap = values
        .len()
        .saturating_mul(owner_length.saturating_add(180))
        .saturating_add(names.saturating_mul(3))
        .saturating_add(value_refs.len().saturating_mul(96))
        .saturating_add(2);
    let mut out = Vec::with_capacity(cap);
    // What stands between a value's digest and its name in its reference: no
    // character of it is ever escaped.
    let mut reference = b"\",\"ref\":\"".to_vec();
    keys::write_named_value_prefix(&mut reference, partition, owner);
    out.push(b'{');
    let mut first = true;
    for (name, named) in values {
        if !first {
            out.push(b',');
        }
        first = false;
        string(&mut out, name);
        out.extend_from_slice(b":{\"digest\":\"");
        out.extend_from_slice(named.digest());
        out.extend_from_slice(&reference);
        keys::write_named_value_end(&mut out, name, named.version);
        out.extend_from_slice(b"\",\"version\":");
        // An integer of Elixir's has no more than 63 bits here.
        keys::push_u64(&mut out, named.version.min(i64::MAX.unsigned_abs()));
        out.push(b'}');
    }
    for (name, reference) in value_refs {
        if !first {
            out.push(b',');
        }
        first = false;
        string(&mut out, name);
        out.extend_from_slice(b":{\"digest\":null,\"ref\":");
        string(&mut out, reference);
        out.extend_from_slice(b",\"version\":null}");
    }
    out.push(b'}');
    out
}

#[cfg(test)]
mod tests {
    use super::super::pages::Pages;

    use crate::commands::flow::meta::{Attributes, StateMeta, attributes_term, state_meta_term};
    use crate::commands::flow::record::{NamedValue, attached};
    use crate::commands::flow::term::{Term, map};
    use crate::commands::flow::{json, keys};
    use crate::commands::queue::Partition;

    /// A string as it was written before, a character at a time.
    fn slow(bytes: &[u8]) -> String {
        let mut out = String::from("\"");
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
                    let escaped = format!("\\u{:04x}", u32::from(control));
                    out.push_str(&escaped);
                }
                other => out.push(other),
            }
        }
        out.push('"');
        out
    }

    #[test]
    fn a_string_is_escaped_wherever_its_characters_are() {
        let texts: [&[u8]; 7] = [
            b"plain text that is longer than one step of the search is",
            b"\"\\\n\r\t\x08\x0c\x00\x1f\x7f",
            "h\u{e9}llo \u{1f600} \u{2028}".as_bytes(),
            b"\xff\xfe broken \xe2\x82 bytes \xf0\x9f\x98",
            b"\xe2\x82",
            b"",
            b"\xc0\x80\xed\xa0\x80",
        ];
        for (at, text) in texts.into_iter().enumerate() {
            for front in 0..70 {
                let mut bytes = vec![b'a'; front];
                bytes.extend_from_slice(text);
                bytes.resize(bytes.len() + (at * front) % 41, b'z');
                let mut fast = Vec::new();
                super::string(&mut fast, &bytes);
                assert_eq!(
                    fast,
                    slow(&bytes).into_bytes(),
                    "text {at} after {front} bytes"
                );
            }
        }
    }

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
        let values = Pages::from([
            (b"a\"b".to_vec(), NamedValue::new(1, b"hello".to_vec())),
            (b"cfg".to_vec(), NamedValue::new(7, b"world".to_vec())),
        ]);
        let value_refs = Pages::from([(b"ext".to_vec(), b"f:{1}:v:s:k\"1:1".to_vec())]);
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
