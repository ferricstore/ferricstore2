//! JSON, as the HTTP API's two JSON envelopes carry values (ADR-038).
//!
//! Read through `serde_json`: a string is a term's binary, an object a map
//! by key (a repeated key keeps its last value, as Jason reads it), a
//! number an integer when it fits 64 signed bits and has no fraction or
//! exponent, a float otherwise. Written by hand in two forms: plain
//! (`ferricstore-json-v1` aside, a binary is a string and a map an object,
//! so only text fits) and binary-safe (every binary is
//! `{"$ferricstore_bytes": <base64>}` and every map
//! `{"$ferricstore_map": [[key, value], ...]}`).

#[cfg(test)]
mod tests;

use std::io::Write as _;

use serde_json::Value;
use wf_application::commands::flow::Term;

use super::base64;
use super::marker::{BYTES, MAP};

fn term(value: Value) -> Option<Term> {
    Some(match value {
        Value::Null => Term::Nil,
        Value::Bool(value) => Term::Bool(value),
        Value::Number(number) => match (number.as_i64(), number.is_u64()) {
            (Some(value), _) => Term::Int(value),
            // An integer past 64 signed bits fits no term.
            (None, true) => return None,
            (None, false) => Term::Float(number.as_f64()?),
        },
        Value::String(text) => Term::Bin(text.into_bytes()),
        Value::Array(items) => Term::List(items.into_iter().map(term).collect::<Option<_>>()?),
        Value::Object(entries) => Term::Map(
            entries
                .into_iter()
                .map(|(key, value)| Some((key.into_bytes(), term(value)?)))
                .collect::<Option<_>>()?,
        ),
    })
}

/// The term of JSON text; `None` when `body` is not exactly one JSON value
/// or holds an integer past 64 signed bits.
pub(crate) fn read(body: &[u8]) -> Option<Term> {
    serde_json::from_slice::<Value>(body).ok().and_then(term)
}

/// Appends `bytes` as a JSON string, escaped as Jason escapes it; `None`
/// when they are not UTF-8.
pub(crate) fn string(out: &mut Vec<u8>, bytes: &[u8]) -> Option<()> {
    let text = std::str::from_utf8(bytes).ok()?;
    let raw = text.as_bytes();
    out.reserve(raw.len().saturating_add(2));
    out.push(b'"');
    let mut start = 0_usize;
    for (index, &byte) in raw.iter().enumerate() {
        let escaped = match byte {
            b'"' => Some(b"\\\"".as_slice()),
            b'\\' => Some(b"\\\\".as_slice()),
            b'\n' => Some(b"\\n".as_slice()),
            b'\r' => Some(b"\\r".as_slice()),
            b'\t' => Some(b"\\t".as_slice()),
            0x08 => Some(b"\\b".as_slice()),
            0x0c => Some(b"\\f".as_slice()),
            0x00..=0x1f => None,
            _ => continue,
        };
        if index > start
            && let Some(clean) = raw.get(start..index)
        {
            out.extend_from_slice(clean);
        }
        if let Some(seq) = escaped {
            out.extend_from_slice(seq);
        } else {
            // Writing to a vector cannot fail.
            let _written = write!(out, "\\u{byte:04X}");
        }
        start = index.saturating_add(1);
    }
    if let Some(tail) = raw.get(start..) {
        out.extend_from_slice(tail);
    }
    out.push(b'"');
    Some(())
}

/// Appends a number: an integer as its digits, a float in its shortest
/// form that reads back the same, and `null` for one JSON cannot carry.
fn number(out: &mut Vec<u8>, value: &Term) {
    // Writing to a vector cannot fail.
    let _written = match value {
        Term::Int(value) => write!(out, "{value}"),
        Term::Float(value) if value.is_finite() => write!(out, "{value:?}"),
        _ => out.write_all(b"null"),
    };
}

/// Appends `value` in the plain form; `None` when a binary or a key is not
/// UTF-8.
pub(crate) fn plain(out: &mut Vec<u8>, value: &Term) -> Option<()> {
    match value {
        Term::Nil => out.extend_from_slice(b"null"),
        Term::Bool(true) => out.extend_from_slice(b"true"),
        Term::Bool(false) => out.extend_from_slice(b"false"),
        Term::Int(_) | Term::Float(_) => number(out, value),
        Term::Bin(bytes) => string(out, bytes)?,
        Term::List(items) => {
            out.push(b'[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                plain(out, item)?;
            }
            out.push(b']');
        }
        Term::Map(entries) => {
            out.push(b'{');
            for (index, (key, entry)) in entries.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                string(out, key)?;
                out.push(b':');
                plain(out, entry)?;
            }
            out.push(b'}');
        }
    }
    Some(())
}

/// Appends `bytes` under the binary marker.
fn marked_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(b"{\"");
    out.extend_from_slice(BYTES);
    out.extend_from_slice(b"\":\"");
    base64::encode(bytes, out);
    out.extend_from_slice(b"\"}");
}

/// Appends `value` in the binary-safe form.
pub(crate) fn safe(out: &mut Vec<u8>, value: &Term) {
    match value {
        Term::Nil => out.extend_from_slice(b"null"),
        Term::Bool(true) => out.extend_from_slice(b"true"),
        Term::Bool(false) => out.extend_from_slice(b"false"),
        Term::Int(_) | Term::Float(_) => number(out, value),
        Term::Bin(bytes) => marked_bytes(out, bytes),
        Term::List(items) => {
            out.push(b'[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                safe(out, item);
            }
            out.push(b']');
        }
        Term::Map(entries) => {
            out.extend_from_slice(b"{\"");
            out.extend_from_slice(MAP);
            out.extend_from_slice(b"\":[");
            for (index, (key, entry)) in entries.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                out.push(b'[');
                marked_bytes(out, key);
                out.push(b',');
                safe(out, entry);
                out.push(b']');
            }
            out.extend_from_slice(b"]}");
        }
    }
}

#[cfg(test)]
mod chunk_tests {
    use super::string;

    fn encoded(bytes: &[u8]) -> Option<String> {
        let mut out = Vec::new();
        string(&mut out, bytes)?;
        String::from_utf8(out).ok()
    }

    #[test]
    fn chunked_string_handles_boundary_and_clean_runs() {
        assert_eq!(encoded(b"").as_deref(), Some("\"\""));
        assert_eq!(
            encoded(b"plain-ascii-run").as_deref(),
            Some("\"plain-ascii-run\"")
        );
        assert_eq!(encoded(b"\nleading").as_deref(), Some("\"\\nleading\""));
        assert_eq!(encoded(b"trailing\"").as_deref(), Some("\"trailing\\\"\""));
        assert_eq!(
            encoded(b"\"\\\x00\x1f").as_deref(),
            Some("\"\\\"\\\\\\u0000\\u001F\"")
        );
    }
}
