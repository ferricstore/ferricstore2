use std::collections::BTreeMap;

use super::super::super::create::MaxActive;
use super::super::super::meta::{Attributes, StateMeta};
use super::super::super::term::{Term, map};
use super::super::{Query, parse, run};
use super::{
    AttrSource, BoundedTopK, NativeWalk, OrderPrefix, RowRef, StateMetaSource, StubRow,
    finish_page, needs_state_meta, project_row, satisfies_row, satisfies_stub,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

struct Sample {
    id: Vec<u8>,
    state: Vec<u8>,
    priority: u8,
    created_at_ms: u64,
    updated_at_ms: u64,
    next_run_at_ms: Option<u64>,
    max_active_ms: Option<MaxActive>,
    correlation_id: Option<Vec<u8>>,
    root_flow_id: Option<Vec<u8>>,
    attributes: Attributes,
    state_meta: StateMeta,
    attrs_wire: Vec<u8>,
    state_meta_wire: Vec<u8>,
}

fn encode_attrs(attrs: &Attributes) -> Vec<u8> {
    let mut buf = Vec::new();
    let entries = attrs
        .iter()
        .map(|(k, v)| (k.as_bytes().to_vec(), v.clone()))
        .collect();
    let _ = Term::Map(entries).encode(&mut buf);
    buf
}

fn encode_state_meta(sm: &StateMeta) -> Vec<u8> {
    let mut buf = Vec::new();
    let entries = sm
        .iter()
        .map(|(s, inner)| {
            let m = inner
                .iter()
                .map(|(k, v)| (k.as_bytes().to_vec(), v.clone()))
                .collect();
            (s.as_bytes().to_vec(), Term::Map(m))
        })
        .collect();
    let _ = Term::Map(entries).encode(&mut buf);
    buf
}

impl Sample {
    fn new(
        (id, state, priority): (&str, &str, u8),
        (updated_at_ms, next_run_at_ms, max_active_ms): (u64, Option<u64>, Option<MaxActive>),
        (attributes, state_meta): (Attributes, StateMeta),
    ) -> Self {
        let attrs_wire = encode_attrs(&attributes);
        let state_meta_wire = encode_state_meta(&state_meta);
        Self {
            id: id.as_bytes().to_vec(),
            state: state.as_bytes().to_vec(),
            priority,
            created_at_ms: updated_at_ms.saturating_sub(10),
            updated_at_ms,
            next_run_at_ms,
            max_active_ms,
            correlation_id: (priority == 0).then(|| b"corr-1".to_vec()),
            root_flow_id: (priority == 1).then(|| b"root-custom".to_vec()),
            attributes,
            state_meta,
            attrs_wire,
            state_meta_wire,
        }
    }

    fn row(&self, use_wire: bool) -> RowRef<'_> {
        RowRef {
            id: &self.id,
            partition_key: b"p0",
            flow_type: b"orders",
            state: &self.state,
            version: 3,
            priority: self.priority,
            created_at_ms: self.created_at_ms,
            updated_at_ms: self.updated_at_ms,
            next_run_at_ms: self.next_run_at_ms,
            lease_deadline_ms: 0,
            attempts: 1,
            run_state: None,
            max_active_ms: self.max_active_ms,
            parent_flow_id: None,
            root_flow_id: self.root_flow_id.as_deref(),
            correlation_id: self.correlation_id.as_deref(),
            attributes: if use_wire {
                AttrSource::Wire(&self.attrs_wire)
            } else {
                AttrSource::Map(&self.attributes)
            },
            state_meta: if use_wire {
                StateMetaSource::Wire(&self.state_meta_wire)
            } else {
                StateMetaSource::Map(&self.state_meta)
            },
        }
    }

    fn stub(&self) -> StubRow<'_> {
        StubRow {
            id: &self.id,
            partition_key: b"p0",
            flow_type: b"orders",
            state: &self.state,
            priority: self.priority,
            updated_at_ms: self.updated_at_ms,
        }
    }

    fn reference_row(&self) -> Term {
        project_row(&self.row(false), None)
    }
}

fn samples() -> Vec<Sample> {
    let mut a1 = Attributes::new();
    a1.insert("tier".to_owned(), Term::text("gold"));
    a1.insert("score".to_owned(), Term::Int(42));
    a1.insert("active".to_owned(), Term::Bool(true));
    a1.insert(
        "tags".to_owned(),
        Term::List(vec![Term::text("vip"), Term::text("eu")]),
    );
    let mut sm1_inner = BTreeMap::new();
    sm1_inner.insert("step".to_owned(), Term::text("ship"));
    let mut sm1 = StateMeta::new();
    sm1.insert("completed".to_owned(), sm1_inner);

    let mut a2 = Attributes::new();
    a2.insert("tier".to_owned(), Term::text("silver"));
    a2.insert("score".to_owned(), Term::Int(10));
    a2.insert("nullable".to_owned(), Term::Nil);

    vec![
        Sample::new(
            ("run-1", "completed", 0),
            (1_000, Some(2_000), Some(MaxActive::Ms(5_000))),
            (a1, sm1),
        ),
        Sample::new(
            ("run-2", "completed", 2),
            (1_000, None, Some(MaxActive::Infinity)),
            (a2, StateMeta::new()),
        ),
        Sample::new(
            ("run-3", "failed", 1),
            (1_500, Some(3_000), None),
            (Attributes::new(), StateMeta::new()),
        ),
        Sample::new(
            ("run-4", "completed", 0),
            (2_000, None, None),
            (Attributes::new(), StateMeta::new()),
        ),
    ]
}

fn parse_fql(fql: &str, params: &[(Vec<u8>, Term)]) -> TestResult<Query> {
    let mut fields = vec![("version", Term::text("FQL1")), ("query", Term::text(fql))];
    if !params.is_empty() {
        fields.push(("params", Term::Map(params.to_vec())));
    }
    parse(&map(fields)).map_err(|failure| format!("parse {fql}: {failure:?}").into())
}

fn eval_topk(
    query: &Query,
    data: &[Sample],
    key: &[u8; 32],
    now: u64,
    use_wire: bool,
) -> TestResult<Term> {
    let mut topk =
        BoundedTopK::<Term>::new(query, key, now).map_err(|failure| format!("{failure:?}"))?;
    for sample in data {
        let row = sample.row(use_wire);
        if satisfies_row(query, &row) {
            let prefix = OrderPrefix::of_row(&row, &query.order_by);
            topk.offer(prefix, row.id, || {
                project_row(&row, query.projection.as_deref())
            });
        }
    }
    Ok(finish_page(
        query,
        topk.into_sorted_vec(),
        (key, now),
        data.len(),
    ))
}

fn run_reference(query: &Query, data: &[Sample], key: [u8; 32], now: u64) -> TestResult<Term> {
    run::runs(
        query,
        run::Runs {
            rows: data.iter().map(Sample::reference_row).collect(),
            key,
            now_ms: now,
        },
    )
    .map_err(|failure| format!("{failure:?}").into())
}

#[test]
fn map_and_wire_eval_match_reference_evaluator_across_predicates_and_projections() -> TestResult {
    let data = samples();
    let key = [7_u8; 32];
    let now = 10_000;
    let queries = [
        "FROM runs WHERE partition_key = 'p0' AND attribute.tier = 'gold' ORDER BY priority ASC LIMIT 10 RETURN RECORDS",
        "FROM runs WHERE partition_key = 'p0' AND attribute.tags = 'vip' ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS (run_id, attribute.tier, state_meta.completed.step)",
        "FROM runs WHERE partition_key = 'p0' AND attribute.score BETWEEN 10 AND 50 ORDER BY next_run_at_ms ASC, updated_at_ms DESC LIMIT 10 RETURN RECORDS (run_id, next_run_at_ms, max_active_ms)",
        "FROM runs WHERE partition_key = 'p0' AND attribute.nullable IS NULL ORDER BY updated_at_ms ASC LIMIT 10 RETURN RECORDS (run_id, attributes)",
        "FROM runs WHERE partition_key = 'p0' AND attribute.tier IS MISSING AND correlation_id IS NULL ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS (run_id, root_flow_id, correlation_id)",
        "FROM runs WHERE partition_key = 'p0' AND max_active_ms IS MISSING ORDER BY priority DESC LIMIT 10 RETURN RECORDS",
    ];
    for fql in queries {
        let query = parse_fql(fql, &[])?;
        let expected = run_reference(&query, &data, key, now)?;
        for use_wire in [false, true] {
            let actual = eval_topk(&query, &data, &key, now, use_wire)?;
            assert_eq!(actual, expected, "mismatch for {fql} (wire={use_wire})");
        }
    }
    Ok(())
}

#[test]
fn bounded_topk_and_native_walk_paginate_identically_with_cursors() -> TestResult {
    let data = samples();
    let key = [9_u8; 32];
    let now = 20_000;

    let q1 = parse_fql(
        "FROM runs WHERE partition_key = 'p0' ORDER BY next_run_at_ms ASC, updated_at_ms DESC LIMIT 2 RETURN RECORDS (run_id)",
        &[],
    )?;
    let page1 = eval_topk(&q1, &data, &key, now, true)?;
    assert_eq!(page1, run_reference(&q1, &data, key, now)?);
    let cursor_term = page1
        .get(b"page")
        .and_then(|p| p.get(b"cursor"))
        .cloned()
        .ok_or("missing cursor")?;
    assert!(matches!(cursor_term, Term::Bin(_)));

    let q2 = parse_fql(
        "FROM runs WHERE partition_key = 'p0' ORDER BY next_run_at_ms ASC, updated_at_ms DESC LIMIT 2 CURSOR @c RETURN RECORDS (run_id)",
        &[(b"c".to_vec(), cursor_term)],
    )?;
    assert_eq!(
        eval_topk(&q2, &data, &key, now, true)?,
        run_reference(&q2, &data, key, now)?
    );

    let wq = parse_fql(
        "FROM runs WHERE partition_key = 'p0' AND priority = 0 ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS (run_id, priority)",
        &[],
    )?;
    let mut walk = NativeWalk::new(&wq, key, now).map_err(|failure| format!("{failure:?}"))?;
    for ts in [2_000_u64, 1_500, 1_000] {
        for sample in data.iter().filter(|s| s.updated_at_ms == ts) {
            if satisfies_stub(&wq, &sample.stub()) {
                walk.offer_row(&sample.row(true));
            } else {
                walk.count_rejected();
            }
        }
        if !walk.finish_time() {
            break;
        }
    }
    assert_eq!(walk.finish(), run_reference(&wq, &data, key, now)?);
    Ok(())
}

#[test]
fn bounded_topk_may_accept_and_exceeds_worst_prefix_match_offer_semantics() -> TestResult {
    let key = [11_u8; 32];
    let now = 30_000;
    let query = parse_fql(
        "FROM runs WHERE partition_key = 'p0' ORDER BY priority DESC, updated_at_ms DESC LIMIT 1 RETURN RECORDS (run_id)",
        &[],
    )?;
    let make_stub = |id: &'static [u8], priority: u8, updated_at_ms: u64| StubRow {
        id,
        partition_key: b"p0",
        flow_type: b"orders",
        state: b"completed",
        priority,
        updated_at_ms,
    };

    let mut topk =
        BoundedTopK::<&'static [u8]>::new(&query, &key, now).map_err(|f| format!("{f:?}"))?;
    assert!(!topk.is_full());
    let hi = make_stub(b"hi", 9, 5_000);
    let mid = make_stub(b"mid", 5, 4_000);
    let lo = make_stub(b"lo", 1, 9_000);
    let hi_p = OrderPrefix::of_stub(&hi, &query.order_by);
    let mid_p = OrderPrefix::of_stub(&mid, &query.order_by);
    let lo_p = OrderPrefix::of_stub(&lo, &query.order_by);

    assert!(topk.may_accept(&lo_p, lo.id));
    topk.offer(hi_p, hi.id, || hi.id);
    assert!(!topk.is_full());
    topk.offer(mid_p, mid.id, || mid.id);
    assert!(topk.is_full());

    // Worse prefix is rejected without SHA-256 and signals early exit.
    assert!(!topk.may_accept(&lo_p, lo.id));
    assert!(topk.exceeds_worst_prefix(&lo_p));

    // Better prefix is accepted and does not exceed worst.
    let better = make_stub(b"better", 7, 1_000);
    let better_p = OrderPrefix::of_stub(&better, &query.order_by);
    assert!(topk.may_accept(&better_p, better.id));
    assert!(!topk.exceeds_worst_prefix(&better_p));

    // Exact prefix tie with worst does NOT trigger exceeds_worst_prefix, and
    // may_accept resolves strictly by sha256(id).
    let tie = make_stub(b"mid-tie-candidate", 5, 4_000);
    let tie_p = OrderPrefix::of_stub(&tie, &query.order_by);
    assert!(!topk.exceeds_worst_prefix(&tie_p));
    let expected_accept = tie_p.with_id(tie.id) < mid_p.with_id(mid.id);
    assert_eq!(topk.may_accept(&tie_p, tie.id), expected_accept);

    // Cursor exclusion rejects <= cursor and accepts > cursor.
    let page1 = finish_page(
        &query,
        vec![
            (hi_p.with_id(hi.id), Term::Bin(hi.id.to_vec())),
            (mid_p.with_id(mid.id), Term::Bin(mid.id.to_vec())),
        ],
        (&key, now),
        2,
    );
    let cursor = page1
        .get(b"page")
        .and_then(|p| p.get(b"cursor"))
        .cloned()
        .ok_or("missing cursor")?;
    let q2 = parse_fql(
        "FROM runs WHERE partition_key = 'p0' ORDER BY priority DESC, updated_at_ms DESC LIMIT 1 CURSOR @c RETURN RECORDS (run_id)",
        &[(b"c".to_vec(), cursor)],
    )?;
    let topk2 = BoundedTopK::<&'static [u8]>::new(&q2, &key, now).map_err(|f| format!("{f:?}"))?;
    assert!(!topk2.may_accept(&hi_p, hi.id));
    assert!(topk2.may_accept(&mid_p, mid.id));
    assert!(topk2.may_accept(&lo_p, lo.id));

    // needs_state_meta accuracy across COUNT, projected RECORDS, and full RECORDS.
    assert!(!needs_state_meta(&parse_fql(
        "FROM runs WHERE partition_key = 'p0' AND attribute.tier = 'gold' RETURN COUNT",
        &[],
    )?));
    assert!(needs_state_meta(&parse_fql(
        "FROM runs WHERE partition_key = 'p0' AND state_meta.completed.step = 'ship' RETURN COUNT",
        &[],
    )?));
    assert!(!needs_state_meta(&parse_fql(
        "FROM runs WHERE partition_key = 'p0' ORDER BY updated_at_ms DESC LIMIT 5 RETURN RECORDS (run_id, attributes)",
        &[],
    )?));
    assert!(needs_state_meta(&parse_fql(
        "FROM runs WHERE partition_key = 'p0' ORDER BY updated_at_ms DESC LIMIT 5 RETURN RECORDS (run_id, state_meta)",
        &[],
    )?));
    assert!(needs_state_meta(&parse_fql(
        "FROM runs WHERE partition_key = 'p0' ORDER BY updated_at_ms DESC LIMIT 5 RETURN RECORDS",
        &[],
    )?));
    Ok(())
}
