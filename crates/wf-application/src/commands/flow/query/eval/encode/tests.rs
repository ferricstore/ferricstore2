//! Differential tests proving zero-`Term` query wire encoding (`encode_row_into`,
//! `encode_page`, `encode_count`) and lazy `Query::digest()` match the legacy
//! `Term` path byte-for-byte.

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};

use super::super::super::super::create::MaxActive;
use super::super::super::super::meta::{Attributes, StateMeta};
use super::super::super::super::term::{Term, map};
use super::super::super::{ParamRef, Query, answer, parse, parse_borrowed};
use super::super::{AttrSource, OrderPrefix, RowRef, StateMetaSource, finish_page, project_row};
use super::{RowSlab, WireFormat, encode_count, encode_page, encode_row_into};

fn query_of(text: &str, params: Vec<(&str, Term)>) -> Result<Query, String> {
    let args = map(vec![
        ("version", Term::text("FQL1")),
        ("query", Term::text(text)),
        ("params", map(params)),
    ]);
    parse(&args).map_err(|e| e.to_string())
}

fn wire_encode(term: &Term) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    term.encode(&mut out).ok_or("term encode failed")?;
    Ok(out)
}

#[test]
fn lazy_digest_matches_eager_debug_format_and_parse_borrowed_matches_parse() -> Result<(), String> {
    let text = "FROM runs WHERE partition_key = @p AND type = @t AND priority = @pr ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS";
    let generic = query_of(
        text,
        vec![
            ("p", Term::text("tenant-a")),
            ("t", Term::text("orders")),
            ("pr", Term::Int(2)),
        ],
    )?;
    let borrowed = parse_borrowed(
        b"FQL1",
        text.as_bytes(),
        &[
            (b"p", ParamRef::Bin(b"tenant-a")),
            (b"t", ParamRef::Bin(b"orders")),
            (b"pr", ParamRef::Int(2)),
        ],
    )
    .map_err(|e| e.to_string())?;
    assert_eq!(generic, borrowed);

    let expected: [u8; 32] = Sha256::new()
        .chain_update(format!(
            "{:?}|{:?}|{:?}|{:?}",
            generic.source, generic.shape, generic.predicates, generic.order_by
        ))
        .finalize()
        .into();
    assert_eq!(generic.digest(), &expected);
    assert_eq!(borrowed.digest(), &expected);
    let fresh = query_of(
        text,
        vec![
            ("p", Term::text("tenant-a")),
            ("t", Term::text("orders")),
            ("pr", Term::Int(2)),
        ],
    )?;
    assert_eq!(generic, fresh);
    Ok(())
}

#[test]
fn encode_count_typed_matches_term_encode_byte_for_byte() -> Result<(), String> {
    let query = query_of(
        "FROM runs WHERE partition_key = @p AND type = @t RETURN COUNT",
        vec![("p", Term::text("p1")), ("t", Term::text("orders"))],
    )?;
    for (total, scanned) in [(0, 0), (0, 5), (42, 100)] {
        let legacy = answer::count_with_usage(&query, total, scanned);
        let expected = wire_encode(&legacy)?;
        let encoded = encode_count(WireFormat::Typed, &query, total, scanned)
            .ok_or("encode_count returned None")?;
        assert!(!encoded.compact);
        assert_eq!(encoded.bytes.as_ref(), expected.as_slice());
    }
    Ok(())
}

struct SampleMeta {
    attrs: Attributes,
    attrs_wire: Vec<u8>,
    sm: StateMeta,
    sm_wire: Vec<u8>,
    empty_wire: Vec<u8>,
}

fn sample_attrs_and_sm() -> Result<SampleMeta, String> {
    let mut attrs = Attributes::new();
    attrs.insert("region".to_owned(), Term::text("eu-west"));
    attrs.insert("tier".to_owned(), Term::Int(3));
    attrs.insert(
        "tags".to_owned(),
        Term::List(vec![Term::text("vip"), Term::text("fast")]),
    );
    let attrs_wire = wire_encode(&Term::Map(
        attrs
            .iter()
            .map(|(k, v)| (k.as_bytes().to_vec(), v.clone()))
            .collect(),
    ))?;
    let mut sm = StateMeta::new();
    let mut q_meta = BTreeMap::new();
    q_meta.insert("attempt".to_owned(), Term::Int(2));
    q_meta.insert("worker".to_owned(), Term::text("w-9"));
    sm.insert("queued".to_owned(), q_meta);
    let mut r_meta = BTreeMap::new();
    r_meta.insert("host".to_owned(), Term::text("n-1"));
    sm.insert("running".to_owned(), r_meta);
    let sm_wire = wire_encode(&Term::Map(
        sm.iter()
            .map(|(s, entries)| {
                (
                    s.as_bytes().to_vec(),
                    Term::Map(
                        entries
                            .iter()
                            .map(|(k, v)| (k.as_bytes().to_vec(), v.clone()))
                            .collect(),
                    ),
                )
            })
            .collect(),
    ))?;
    let empty_wire = wire_encode(&Term::Map(Vec::new()))?;
    Ok(SampleMeta {
        attrs,
        attrs_wire,
        sm,
        sm_wire,
        empty_wire,
    })
}

fn sample_rows(m: &SampleMeta) -> [RowRef<'_>; 3] {
    [
        RowRef {
            id: b"run-1",
            partition_key: b"p1",
            flow_type: b"orders",
            state: b"queued",
            version: 4,
            priority: 2,
            created_at_ms: 1000,
            updated_at_ms: 2000,
            next_run_at_ms: Some(2500),
            lease_deadline_ms: 3000,
            attempts: 1,
            run_state: Some(b"step-a"),
            max_active_ms: Some(MaxActive::Ms(60_000)),
            parent_flow_id: Some(b"parent-1"),
            root_flow_id: Some(b"root-1"),
            correlation_id: Some(b"corr-1"),
            attributes: AttrSource::Map(&m.attrs),
            state_meta: StateMetaSource::Map(&m.sm),
        },
        RowRef {
            id: b"run-2",
            partition_key: b"p1",
            flow_type: b"orders",
            state: b"completed",
            version: 7,
            priority: 0,
            created_at_ms: 1100,
            updated_at_ms: 2100,
            next_run_at_ms: None,
            lease_deadline_ms: 0,
            attempts: 2,
            run_state: None,
            max_active_ms: Some(MaxActive::Infinity),
            parent_flow_id: None,
            root_flow_id: None,
            correlation_id: None,
            attributes: AttrSource::Wire(&m.attrs_wire),
            state_meta: StateMetaSource::Wire(&m.sm_wire),
        },
        RowRef {
            id: b"run-3",
            partition_key: b"p1",
            flow_type: b"orders",
            state: b"failed",
            version: 1,
            priority: 1,
            created_at_ms: 1200,
            updated_at_ms: 2200,
            next_run_at_ms: None,
            lease_deadline_ms: 0,
            attempts: 0,
            run_state: None,
            max_active_ms: None,
            parent_flow_id: None,
            root_flow_id: None,
            correlation_id: None,
            attributes: AttrSource::Wire(&m.empty_wire),
            state_meta: StateMetaSource::Wire(&m.empty_wire),
        },
    ]
}

#[test]
fn encode_page_typed_matches_finish_page_across_hot_wire_and_projections() -> Result<(), String> {
    let meta = sample_attrs_and_sm()?;
    let rows = sample_rows(&meta);

    let queries = [
        "FROM runs WHERE partition_key = @p ORDER BY updated_at_ms DESC LIMIT 2 RETURN RECORDS",
        "FROM runs WHERE partition_key = @p ORDER BY updated_at_ms DESC LIMIT 5 RETURN RECORDS",
        "FROM runs WHERE partition_key = @p ORDER BY updated_at_ms DESC LIMIT 2 RETURN RECORDS (run_id, state, priority, max_active_ms)",
        "FROM runs WHERE partition_key = @p ORDER BY updated_at_ms DESC LIMIT 5 RETURN RECORDS (attribute.tier, attribute.region, attribute.missing, run_id)",
        "FROM runs WHERE partition_key = @p ORDER BY updated_at_ms DESC LIMIT 5 RETURN RECORDS (attributes, attribute.region, state_meta.running.host, state_meta.queued.worker, state_meta.queued.attempt)",
        "FROM runs WHERE partition_key = @p ORDER BY updated_at_ms DESC LIMIT 5 RETURN RECORDS (state_meta, state_meta.queued.attempt)",
    ];
    let key = [7_u8; 32];
    let now_ms = 5_000;

    for text in queries {
        let query = query_of(text, vec![("p", Term::text("p1"))])?;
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
        let legacy_term = finish_page(&query, legacy_winners, (&key, now_ms), 12);
        let expected = wire_encode(&legacy_term)?;

        let mut slab = RowSlab::with_capacity(512);
        let mut ranges = Vec::new();
        for r in &rows {
            let sk = OrderPrefix::of_row(r, &query.order_by).with_id(r.id);
            let range = slab
                .push_row(WireFormat::Typed, r, query.projection.as_deref())
                .ok_or("push_row failed")?;
            ranges.push((sk, range));
        }
        let has_more = ranges.len() > limit;
        ranges.truncate(limit);
        let last_key = ranges.last().map(|(k, _)| *k);
        let row_count = ranges.len();
        let encoded = encode_page(
            WireFormat::Typed,
            &query,
            has_more,
            last_key.as_ref().map(super::super::SmallSortKey::as_slice),
            (&key, now_ms),
            (12, row_count, 512),
            |out| {
                for (_, range) in &ranges {
                    out.extend_from_slice(slab.slice(range.clone()));
                }
                Some(())
            },
        )
        .ok_or("encode_page returned None")?;
        assert!(!encoded.compact);
        assert_eq!(encoded.bytes.as_ref(), expected.as_slice(), "query={text}");

        for r in &rows {
            let mut compact_row = Vec::new();
            assert_eq!(
                encode_row_into(
                    WireFormat::Compact,
                    r,
                    query.projection.as_deref(),
                    &mut compact_row
                ),
                Some(()),
                "compact row failed for {text}"
            );
        }
    }
    Ok(())
}
