//! Compact `flow_query_result_v1` and `flow_record_v1` replies against the
//! shared SDK fixture and the shapes the reference encoder refuses.

use wf_application::commands::flow::Term;

use super::{
    compact_flow_record_from_typed_into, compact_flow_record_into, compact_query_result_into,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const CONTRACT: &str = "ferric.flow.query.result/v1";

fn entries(pairs: Vec<(&str, Term)>) -> Term {
    Term::Map(
        pairs
            .into_iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value))
            .collect(),
    )
}

fn hex(text: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let digits = text.as_bytes();
    digits
        .chunks(2)
        .map(|pair| {
            let pair = std::str::from_utf8(pair)?;
            Ok(u8::from_str_radix(pair, 16)?)
        })
        .collect()
}

fn usage(scanned: i64, hydrated: i64, results: i64, response_bytes: i64) -> Term {
    entries(vec![
        ("range_seeks", Term::Int(0)),
        ("range_pages", Term::Int(0)),
        ("scanned_entries", Term::Int(scanned)),
        ("scanned_bytes", Term::Int(0)),
        ("hydrated_records", Term::Int(hydrated)),
        ("residual_checks", Term::Int(0)),
        ("duplicate_entries", Term::Int(0)),
        ("result_records", Term::Int(results)),
        ("response_bytes", Term::Int(response_bytes)),
        ("memory_high_water_bytes", Term::Int(0)),
        ("wall_time_us", Term::Int(0)),
    ])
}

fn quality(exactness: &str, freshness: &str, pagination: &str) -> Term {
    entries(vec![
        ("exactness", Term::text(exactness)),
        ("freshness", Term::text(freshness)),
        ("coverage", Term::text("complete")),
        ("pagination", Term::text(pagination)),
    ])
}

/// The fixture's `projected_page` vector.
fn projected_page() -> Term {
    entries(vec![
        ("version", Term::text(CONTRACT)),
        (
            "records",
            Term::List(vec![entries(vec![
                ("id", Term::text("run-1")),
                ("state", Term::text("failed")),
                ("fields", entries(vec![("invoice_total", Term::Int(42))])),
            ])]),
        ),
        (
            "page",
            entries(vec![("has_more", Term::Bool(false)), ("cursor", Term::Nil)]),
        ),
        (
            "quality",
            quality("authoritative", "current", "authenticated_seek"),
        ),
        ("usage", usage(1, 1, 1, 159)),
    ])
}

/// The fixture's `max_signed_count` vector.
fn max_signed_count() -> Term {
    entries(vec![
        ("version", Term::text(CONTRACT)),
        (
            "result",
            entries(vec![
                ("kind", Term::text("count")),
                ("value", Term::Int(i64::MAX)),
            ]),
        ),
        ("quality", quality("exact", "projection_watermark", "none")),
        ("usage", usage(0, 0, 1, 102)),
    ])
}

fn compact_query(term: &Term) -> Result<Option<Vec<u8>>, Box<dyn std::error::Error>> {
    let mut out = Vec::new();
    let compact = compact_query_result_into(term, &mut out).map_err(|_| "reply too long")?;
    Ok(compact.then_some(out))
}

/// `term` with `key` added to the map at `path` (the top level when empty).
fn with_extra(term: &Term, path: &[&[u8]], key: &str) -> Term {
    let Term::Map(pairs) = term else {
        return term.clone();
    };
    let mut pairs = pairs.clone();
    match path.split_first() {
        None => pairs.push((key.as_bytes().to_vec(), Term::Int(0))),
        Some((head, rest)) => {
            for (name, value) in &mut pairs {
                if name.as_slice() == *head {
                    *value = with_extra(value, rest, key);
                }
            }
        }
    }
    Term::Map(pairs)
}

#[test]
fn the_shared_sdk_fixture_vectors_encode_byte_for_byte() -> TestResult {
    // tests/reference/elixir-baseline/test/fixtures/flow_query_result_v1.json
    let page = "a0000000000200000000000000000000000000000000000000000000000100000000000000000000000000000001000000000000000000000000000000000000000000000001000000000000009f0000000000000000000000000000000000ffffffff0000000100080005040000000572756e2d3104000000066661696c656406000000010000000d696e766f6963655f746f74616c03000000000000002a";
    let count = "a00102010000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000010000000000000066000000000000000000000000000000007fffffffffffffff";
    for (term, payload) in [(projected_page(), page), (max_signed_count(), count)] {
        let mut want = vec![0, 0];
        want.extend(hex(payload)?);
        assert_eq!(compact_query(&term)?, Some(want));
    }
    Ok(())
}

#[test]
fn a_reply_with_a_key_the_codec_has_no_slot_for_stays_typed() -> TestResult {
    let (page, count) = (projected_page(), max_signed_count());
    let shapes = [
        with_extra(&page, &[], "debug"),
        with_extra(&page, &[b"page"], "debug"),
        with_extra(&page, &[b"quality"], "debug"),
        with_extra(&page, &[b"usage"], "debug"),
        with_extra(&count, &[], "debug"),
        with_extra(&count, &[b"result"], "debug"),
    ];
    for shape in shapes {
        assert_eq!(compact_query(&shape)?, None, "{shape:?}");
    }
    Ok(())
}

#[test]
fn a_flow_record_needs_its_id_type_and_state_to_go_compact() {
    let full = vec![
        ("id", Term::text("run-1")),
        ("type", Term::text("orders")),
        ("state", Term::text("queued")),
        ("custom", Term::Int(7)),
    ];
    let mut out = Vec::new();
    assert_eq!(
        compact_flow_record_into(&entries(full.clone()), &mut out),
        Ok(true)
    );
    for missing in ["id", "type", "state"] {
        let partial: Vec<(&str, Term)> = full
            .iter()
            .filter(|(key, _)| *key != missing)
            .cloned()
            .collect();
        let mut out = Vec::new();
        assert_eq!(
            compact_flow_record_into(&entries(partial), &mut out),
            Ok(false),
            "without {missing}"
        );
        assert_eq!(out.len(), 0, "without {missing}");
    }
}

#[test]
fn compact_flow_record_from_typed_matches_term_encoder() {
    let full = entries(vec![
        ("id", Term::text("run-1")),
        ("type", Term::text("orders")),
        ("state", Term::text("completed")),
        ("version", Term::Int(4)),
        ("attributes", entries(vec![("env", Term::text("prod"))])),
        ("indexed_state_meta", Term::text("phase")),
        ("custom_ext", Term::List(vec![Term::Bool(true), Term::Nil])),
    ]);
    let mut typed = Vec::new();
    assert_eq!(full.encode(&mut typed), Some(()));
    let mut from_term = Vec::new();
    assert_eq!(compact_flow_record_into(&full, &mut from_term), Ok(true));
    let mut from_typed = Vec::new();
    assert_eq!(
        compact_flow_record_from_typed_into(&typed, &mut from_typed),
        Ok(true)
    );
    assert_eq!(from_typed, from_term);

    let mut nil_bytes = Vec::new();
    assert_eq!(Term::Nil.encode(&mut nil_bytes), Some(()));
    let mut out = Vec::new();
    assert_eq!(
        compact_flow_record_from_typed_into(&nil_bytes, &mut out),
        Ok(false)
    );
    assert_eq!(out.len(), 0);
}
