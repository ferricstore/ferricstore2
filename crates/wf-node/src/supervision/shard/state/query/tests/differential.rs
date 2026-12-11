//! Differential check of the Wave 2 query engine against the reference
//! evaluator it replaced: every query, page by page, must answer as
//! `run::runs` / `run::events` answer over the full `View::term` rows of the
//! partition's Flows, hot (queued, running) and cold (finished, on disk).
//! Only `usage` may differ (the engine scans less).

use wf_application::commands::flow::history;
use wf_application::commands::flow::query::run;
use wf_application::commands::flow::record::Include;
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::Partition;

use super::super::super::super::command::Logged;
use super::super::super::ShardState;
use super::super::super::records::Placed;
use super::{
    SETTLE, TestResult, apply_changed, create_fast_flow, create_rich_flow, parse_query, shard,
};

const NOW: u64 = 50_000;
/// Pages followed per paginated query.
const PAGES: usize = 8;

/// Deterministic attributes for the `n`th rich Flow.
fn attributes(n: u64) -> Vec<(&'static str, Term)> {
    let mut attrs = Vec::new();
    match n % 3 {
        0 => attrs.push(("tier", Term::text("gold"))),
        1 => attrs.push(("tier", Term::text("silver"))),
        _ => {}
    }
    if n % 4 != 3 {
        attrs.push(("score", Term::Int(i64::try_from(n % 7).unwrap_or(0) * 10)));
    }
    match n % 5 {
        0 => attrs.push((
            "tags",
            Term::List(vec![Term::text("vip"), Term::text("eu")]),
        )),
        1 => attrs.push(("tags", Term::List(vec![Term::text("eu")]))),
        2 => attrs.push(("tags", Term::text("vip"))),
        _ => {}
    }
    if n.is_multiple_of(6) {
        attrs.push(("nullable", Term::Nil));
    }
    attrs
}

/// Rich Flows in `p0`: a third finished (cold once `cool`), a third queued,
/// a third running (leased); fast Flows finished; a few Flows in `p1` that no
/// `p0` query may return. Update times repeat so ties are broken by id.
pub(super) fn seed(shard: &mut ShardState, cool: bool) -> TestResult {
    let p0 = Partition::parse(b"p0");
    let p1 = Partition::parse(b"p1");
    for n in 0..60_u64 {
        let id = format!("r{n:03}");
        let at = 1_000_u64.saturating_add((n / 2).saturating_mul(10));
        let priority = u8::try_from(n % 3).unwrap_or(0);
        let finish = (n % 3 == 0).then(|| at.saturating_add(5).saturating_add(n % 4));
        let attrs = attributes(n);
        create_rich_flow(shard, &p0, (&id, priority, at), &attrs, finish)?;
        if n % 3 == 1 {
            apply_changed(
                shard,
                &Logged::Claim {
                    now: at.saturating_add(3),
                    partition: p0.clone(),
                    id: id.into_bytes(),
                    expected_state: b"queued".to_vec(),
                    worker: b"w9".to_vec(),
                    token: b"t9".to_vec(),
                    lease_ms: 30_000_u64.saturating_add(n.saturating_mul(100)),
                    reclaim: false,
                },
            )?;
        }
    }
    for n in 0..20_u64 {
        let at = 1_200_u64.saturating_add(n.saturating_mul(15));
        create_fast_flow(shard, &p0, format!("f{n:03}").as_bytes(), at)?;
    }
    for n in 0..10_u64 {
        let at = 1_000_u64.saturating_add(n.saturating_mul(10));
        create_rich_flow(
            shard,
            &p1,
            (&format!("q{n:03}"), 0, at),
            &attributes(n),
            None,
        )?;
    }
    if cool {
        shard.cool();
        shard.settle_cold(SETTLE);
    }
    Ok(())
}

/// The full query rows of `partition`, as the old engine built them.
fn reference_rows(shard: &ShardState, partition: &Partition) -> TestResult<Vec<Term>> {
    let defaults = shard.defaults();
    let keys: Vec<_> = shard
        .records
        .keys()
        .filter(|key| key.0 == *partition)
        .cloned()
        .collect();
    let mut rows = Vec::with_capacity(keys.len());
    for key in &keys {
        let (stored, entry) = shard.seen_kv(key).ok_or("a stored Flow did not load")?;
        rows.push(run::row(
            shard
                .view(stored, &entry, &defaults)
                .term(&Include::default()),
        ));
    }
    Ok(rows)
}

/// The reference answer of an event query, as the old engine built it.
fn reference_events(
    shard: &ShardState,
    query: &wf_application::commands::flow::query::Query,
    partition: &Partition,
) -> TestResult<Term> {
    let defaults = shard.defaults();
    let key = query
        .run_id()
        .map(|id| super::super::super::flow_key(partition.clone(), id.to_vec()));
    let events = match key.as_ref().and_then(|key| shard.seen_kv(key)) {
        Some((stored, entry)) => {
            let meta = entry.meta.as_deref().unwrap_or(&defaults);
            entry
                .history
                .events()
                .iter()
                .filter_map(|event| event_of(event, &entry.record, &stored.0, meta))
                .collect()
        }
        None => Vec::new(),
    };
    run::events(query, events, &shard.cursor_key, NOW).map_err(|f| format!("{f:?}").into())
}

/// One history event as the old engine's query row.
fn event_of(
    event: &history::HistoryEvent,
    record: &wf_domain::workflow::WorkflowRecord,
    partition: &Partition,
    meta: &wf_application::commands::flow::record::FlowMeta,
) -> Option<run::Event> {
    let Term::List(parts) = history::event_term(event, record, partition, meta) else {
        return None;
    };
    let mut parts = parts.into_iter();
    let (Some(Term::Bin(event_id)), Some(fields)) = (parts.next(), parts.next()) else {
        return None;
    };
    Some(run::Event {
        order: (event.at, event.version),
        row: run::event_row(event_id, fields),
    })
}

/// `answer` without its `usage` (the engine scans fewer entries).
fn without_usage(answer: Term) -> Term {
    match answer {
        Term::Map(entries) => Term::Map(
            entries
                .into_iter()
                .filter(|(key, _)| key.as_slice() != b"usage")
                .collect(),
        ),
        other => other,
    }
}

fn next_cursor(answer: &Term) -> Option<Term> {
    answer
        .get(b"page")
        .and_then(|page| page.get(b"cursor"))
        .filter(|cursor| matches!(cursor, Term::Bin(_)))
        .cloned()
}

/// Runs `head ... RETURN tail` page by page on both engines.
fn compare(shard: &ShardState, rows: &[Term], (head, tail): (&str, &str)) -> TestResult<usize> {
    let partition = Partition::parse(b"p0");
    let events = head.starts_with("FROM events");
    let mut cursor: Option<Term> = None;
    let mut records = 0_usize;
    for _ in 0..PAGES {
        let (fql, params) = match &cursor {
            Some(token) => (
                format!("{head} CURSOR @c RETURN {tail}"),
                vec![(b"c".to_vec(), token.clone())],
            ),
            None => (format!("{head} RETURN {tail}"), Vec::new()),
        };
        let query = parse_query(&fql, &params)?;
        let expected = if events {
            reference_events(shard, &query, &partition)?
        } else {
            run::runs(
                &query,
                run::Runs {
                    rows: rows.to_vec(),
                    key: shard.cursor_key,
                    now_ms: NOW,
                },
            )
            .map_err(|f| format!("{fql}: reference {f:?}"))?
        };
        let actual = shard
            .query(&query, &partition, NOW)
            .map_err(|error| format!("{fql}: engine {error:?}"))?;
        let (expected, actual) = (without_usage(expected), without_usage(actual));
        if actual != expected {
            return Err(format!("{fql}: engine {actual:?} != reference {expected:?}").into());
        }
        if let Some(Term::List(page)) = expected.get(b"records") {
            records = records.saturating_add(page.len());
        }
        cursor = next_cursor(&expected);
        if cursor.is_none() {
            break;
        }
    }
    Ok(records)
}

const P0: &str = "FROM runs WHERE partition_key = 'p0'";

fn collection_cases() -> Vec<(String, &'static str)> {
    let wheres = [
        "",
        " AND attribute.tier = 'gold'",
        " AND attribute.tags = 'vip'",
        " AND attribute.tags IN ('eu', 'none')",
        " AND attribute.score BETWEEN 10 AND 40",
        " AND attribute.nullable IS NULL",
        " AND attribute.tier IS MISSING",
        " AND attribute.tier IN ('gold', 'silver') AND state = 'completed'",
        " AND state = 'completed' AND priority = 0",
        " AND state = 'running'",
        " AND type = 'jobs'",
        " AND priority IN (1, 2) AND updated_at_ms BETWEEN 1100 AND 1400",
        " AND updated_at_ms FROM 1050 TO 1250",
        " AND run_id IN ('r005', 'r040', 'missing', 'f003', 'r003')",
        " AND correlation_id IS NULL AND parent_flow_id IS NULL",
        " AND root_flow_id = 'r012'",
        " AND max_active_ms IS MISSING AND state = 'queued'",
        " AND created_at_ms BETWEEN 1000 AND 1200",
        " AND lease_deadline_ms = 0",
    ];
    let orders = [
        (" ORDER BY updated_at_ms DESC LIMIT 7", "RECORDS"),
        (
            " ORDER BY updated_at_ms ASC LIMIT 5",
            "RECORDS (run_id, state, attribute.tier, attribute.tags)",
        ),
        (
            " ORDER BY priority DESC LIMIT 6",
            "RECORDS (run_id, priority)",
        ),
        (
            " ORDER BY priority ASC, updated_at_ms DESC LIMIT 6",
            "RECORDS",
        ),
        (
            " ORDER BY created_at_ms ASC LIMIT 6",
            "RECORDS (run_id, created_at_ms)",
        ),
        (
            " ORDER BY next_run_at_ms ASC, updated_at_ms DESC LIMIT 6",
            "RECORDS (run_id, next_run_at_ms)",
        ),
        (
            " ORDER BY lease_deadline_ms DESC LIMIT 5",
            "RECORDS (run_id, lease_deadline_ms, attributes)",
        ),
    ];
    let mut cases = Vec::new();
    for (index, filter) in wheres.iter().enumerate() {
        // Every filter with the native walk, and a rotating second order.
        let (first, first_tail) = orders[0];
        cases.push((format!("{P0}{filter}{first}"), first_tail));
        if let Some((order, tail)) = orders.get(1 + index % (orders.len() - 1)) {
            cases.push((format!("{P0}{filter}{order}"), *tail));
        }
    }
    for (order, tail) in &orders[1..] {
        cases.push((format!("{P0}{order}"), *tail));
    }
    cases
}

#[test]
fn the_wave_2_engine_answers_as_the_reference_evaluator() -> TestResult {
    let mut shard = shard()?;
    seed(&mut shard, true)?;
    let p0 = Partition::parse(b"p0");
    let cold = shard
        .records
        .keys()
        .filter(|key| matches!(shard.records.get(*key), Some(Placed::Cold(_))))
        .count();
    assert!(cold >= 30, "only {cold} Flows went to disk");
    let rows = reference_rows(&shard, &p0)?;
    assert_eq!(rows.len(), 80);

    let mut returned = 0_usize;
    for (head, tail) in collection_cases() {
        returned = returned.saturating_add(compare(&shard, &rows, (&head, tail))?);
    }
    assert!(returned > 300, "the cases returned only {returned} records");

    for filter in [
        "",
        " AND attribute.tier = 'gold'",
        " AND attribute.tags = 'eu' AND state = 'completed'",
        " AND state = 'completed'",
        " AND priority = 1",
        " AND type = 'orders' AND state IN ('completed', 'queued')",
        " AND created_at_ms BETWEEN 1000 AND 1150",
        " AND updated_at_ms FROM 1100 TO 1300 AND attribute.score BETWEEN 0 AND 30",
        " AND attribute.nullable IS NULL",
        " AND run_id IN ('r000', 'r001', 'f019', 'nope')",
    ] {
        compare(&shard, &rows, (&format!("{P0}{filter}"), "COUNT"))?;
    }

    for id in ["r000", "r001", "r002", "f004", "q001", "missing"] {
        let head = format!("{P0} AND run_id = '{id}'");
        compare(&shard, &rows, (&head, "RECORD"))?;
        compare(
            &shard,
            &rows,
            (&head, "RECORD (run_id, state, attribute.tier)"),
        )?;
    }

    for (id, direction) in [
        ("r000", "ASC"),
        ("r003", "DESC"),
        ("r001", "ASC"),
        ("f002", "DESC"),
    ] {
        let head = format!(
            "FROM events WHERE partition_key = 'p0' AND run_id = '{id}' \
             ORDER BY event_id {direction} LIMIT 2"
        );
        let paged = compare(&shard, &rows, (&head, "RECORDS (event_id, fields)"))?;
        assert!(paged >= 2, "{id} had only {paged} events");
    }
    Ok(())
}
