//! Compact `MGET` and `MSET` bodies, as the Python SDK's
//! `_compact_binary_sequence` writes them.

use wf_application::commands::flow::Term;

use super::compact_kv;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn bin(text: &str) -> Vec<u8> {
    let mut out = u32::try_from(text.len())
        .unwrap_or(u32::MAX)
        .to_be_bytes()
        .to_vec();
    out.extend_from_slice(text.as_bytes());
    out
}

fn body(mode: u8, count: u32, items: &[&str]) -> Vec<u8> {
    let mut out = vec![0x94, mode];
    out.extend_from_slice(&count.to_be_bytes());
    for item in items {
        out.extend(bin(item));
    }
    out
}

fn text(value: &str) -> Term {
    Term::Bin(value.as_bytes().to_vec())
}

fn field(name: &str, items: Vec<Term>) -> Term {
    Term::Map(vec![(name.as_bytes().to_vec(), Term::List(items))])
}

#[test]
fn a_compact_mget_reads_its_keys() -> TestResult {
    assert_eq!(
        compact_kv("MGET", &body(2, 2, &["a", "b"]))?,
        field("keys", vec![text("a"), text("b")])
    );
    assert_eq!(compact_kv("MGET", &body(2, 0, &[]))?, field("keys", vec![]));
    Ok(())
}

#[test]
fn a_compact_mset_reads_its_pairs() -> TestResult {
    assert_eq!(
        compact_kv("MSET", &body(1, 2, &["a", "1", "b", ""]))?,
        field(
            "pairs",
            vec![
                Term::List(vec![text("a"), text("1")]),
                Term::List(vec![text("b"), text("")]),
            ]
        )
    );
    Ok(())
}

#[test]
fn a_malformed_compact_body_is_refused() {
    let invalid = |name: &str, bytes: &[u8]| {
        compact_kv(name, bytes)
            .map_err(|error| (error.message().to_owned(), error.is_bad_request()))
    };
    let mget = Err((
        "ERR native compact MGET payload is invalid".to_owned(),
        false,
    ));
    let mset = Err((
        "ERR native compact MSET payload is invalid".to_owned(),
        false,
    ));
    // Wrong mode, short count, trailing bytes, wrong tag.
    assert_eq!(invalid("MGET", &body(1, 1, &["a"])), mget);
    assert_eq!(invalid("MGET", &body(2, 2, &["a"])), mget);
    assert_eq!(invalid("MGET", &body(2, 1, &["a", "b"])), mget);
    let mut tagged = body(2, 1, &["a"]);
    tagged[0] = 0x90;
    assert_eq!(invalid("MGET", &tagged), mget);
    // A pair without its value.
    assert_eq!(invalid("MSET", &body(1, 1, &["a"])), mset);
    assert_eq!(
        invalid("MSET", &body(1, 100_001, &[])),
        Err((
            "ERR native compact collection exceeds max items".to_owned(),
            false
        ))
    );
    assert_eq!(
        invalid("GET", &body(2, 1, &["a"])),
        Err((
            "ERR native compact GET payload is invalid".to_owned(),
            false
        ))
    );
}
