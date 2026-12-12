//! Byte-for-byte differential tests verifying zero-`Term` `encode_count` and
//! `encode_page` (`WireFormat::Compact`) produce identical `0xA0` wire bytes
//! to the legacy `Term` + `encode_compact_query_result` path.

use std::collections::BTreeMap;

use wf_application::commands::flow::create::MaxActive;
use wf_application::commands::flow::meta::{
    Attributes, StateMeta, encode_attributes_into, encode_state_meta_into,
};
use wf_application::commands::flow::query::eval::{
    AttrSource, OrderPrefix, RowRef, SmallSortKey, StateMetaSource, WireFormat, encode_count,
    encode_page, encode_row_into, finish_page, project_row,
};
use wf_application::commands::flow::query::{Query, answer, parse};
use wf_application::commands::flow::term::{Term, map};

use super::{STATUS_OK, encode_compact_query_result};

fn parse_fql(text: &str) -> Result<Query, String> {
    let args = map(vec![
        ("version", Term::text("FQL1")),
        ("query", Term::text(text)),
    ]);
    parse(&args).map_err(|e| e.to_string())
}

fn sample_meta() -> Result<(Attributes, Vec<u8>, StateMeta, Vec<u8>), String> {
    let mut attrs = Attributes::new();
    attrs.insert("region".to_owned(), Term::text("us-east"));
    attrs.insert("tier".to_owned(), Term::Int(2));
    let mut attrs_wire = Vec::new();
    encode_attributes_into(&attrs, &mut attrs_wire).ok_or("attrs encode")?;
    let mut sm = StateMeta::new();
    let mut inner = BTreeMap::new();
    inner.insert("worker".to_owned(), Term::text("w-1"));
    sm.insert("queued".to_owned(), inner);
    let mut sm_wire = Vec::new();
    encode_state_meta_into(&sm, &mut sm_wire).ok_or("sm encode")?;
    Ok((attrs, attrs_wire, sm, sm_wire))
}

#[test]
fn direct_compact_count_matches_term_compact_codec_byte_for_byte() -> Result<(), String> {
    let count_q = parse_fql("FROM runs WHERE partition_key = 'p1' RETURN COUNT")?;
    for (total, scanned) in [(0, 0), (17, 40)] {
        let legacy = answer::count_with_usage(&count_q, total, scanned);
        let mut expected = Vec::new();
        assert_eq!(
            encode_compact_query_result(&legacy, &mut expected),
            Ok(true)
        );
        let direct = encode_count(WireFormat::Compact, &count_q, total, scanned)
            .ok_or("encode_count failed")?;
        assert!(direct.compact);
        let mut actual = STATUS_OK.to_be_bytes().to_vec();
        actual.extend_from_slice(&direct.bytes);
        assert_eq!(actual, expected);
    }
    Ok(())
}

#[test]
fn direct_compact_page_matches_term_compact_codec_byte_for_byte() -> Result<(), String> {
    let (attrs, attrs_wire, sm, sm_wire) = sample_meta()?;
    let rows = [
        RowRef {
            id: b"r1",
            partition_key: b"p1",
            flow_type: b"orders",
            state: b"queued",
            version: 3,
            priority: 2,
            created_at_ms: 100,
            updated_at_ms: 200,
            next_run_at_ms: Some(300),
            lease_deadline_ms: 400,
            attempts: 1,
            run_state: Some(b"rs"),
            max_active_ms: Some(MaxActive::Ms(10_000)),
            parent_flow_id: Some(b"par"),
            root_flow_id: Some(b"root"),
            correlation_id: Some(b"corr"),
            attributes: AttrSource::Map(&attrs),
            state_meta: StateMetaSource::Map(&sm),
        },
        RowRef {
            id: b"r2",
            partition_key: b"p1",
            flow_type: b"orders",
            state: b"completed",
            version: 5,
            priority: 0,
            created_at_ms: 101,
            updated_at_ms: 201,
            next_run_at_ms: None,
            lease_deadline_ms: 0,
            attempts: 2,
            run_state: None,
            max_active_ms: None,
            parent_flow_id: None,
            root_flow_id: None,
            correlation_id: None,
            attributes: AttrSource::Wire(&attrs_wire),
            state_meta: StateMetaSource::Wire(&sm_wire),
        },
    ];
    let key = [9_u8; 32];
    let now_ms = 9_999;
    for fql in [
        "FROM runs WHERE partition_key = 'p1' ORDER BY updated_at_ms DESC LIMIT 1 RETURN RECORDS",
        "FROM runs WHERE partition_key = 'p1' ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS",
        "FROM runs WHERE partition_key = 'p1' ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS (run_id, state, attribute.region, state_meta.queued.worker)",
        "FROM runs WHERE partition_key = 'p1' AND run_id = 'r1' RETURN RECORD",
    ] {
        let query = parse_fql(fql)?;
        let limit = query.limit.unwrap_or(1);
        let legacy_winners: Vec<_> = rows
            .iter()
            .map(|r| {
                (
                    OrderPrefix::of_row(r, &query.order_by).with_id(r.id),
                    project_row(r, query.projection.as_deref()),
                )
            })
            .collect();
        let legacy = finish_page(&query, legacy_winners, (&key, now_ms), 25);
        let mut expected = Vec::new();
        assert_eq!(
            encode_compact_query_result(&legacy, &mut expected),
            Ok(true),
            "legacy compact failed for {fql}"
        );

        let mut keys: Vec<_> = rows
            .iter()
            .map(|r| (OrderPrefix::of_row(r, &query.order_by).with_id(r.id), r))
            .collect();
        let has_more = keys.len() > limit;
        keys.truncate(limit);
        let last_key = keys.last().map(|(k, _)| *k);
        let row_count = keys.len();
        let direct = encode_page(
            WireFormat::Compact,
            &query,
            has_more,
            last_key.as_ref().map(SmallSortKey::as_slice),
            (&key, now_ms),
            (25, row_count, 512),
            |out| {
                for (_, r) in &keys {
                    encode_row_into(WireFormat::Compact, r, query.projection.as_deref(), out)?;
                }
                Some(())
            },
        )
        .ok_or("encode_page failed")?;
        assert!(direct.compact);
        let mut actual = STATUS_OK.to_be_bytes().to_vec();
        actual.extend_from_slice(&direct.bytes);
        assert_eq!(actual, expected, "compact mismatch for {fql}");
    }
    Ok(())
}
