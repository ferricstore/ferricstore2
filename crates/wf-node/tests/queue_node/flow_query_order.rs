//! `FLOW.QUERY` ordered by update time walks the shard's catalog in that
//! order (Elixir's `native` order over its `flow_runs_tenant_*_updated`
//! indexes): a page reads only the rows it returns, a cursor seeks to its
//! row, and pages keep the sorted order, ties broken by the SHA-256 of the
//! id. Any other order is a bounded top-k over the candidates.

use sha2::{Digest, Sha256};
use wf_application::commands::flow::{self, FlowService, Term};
use wf_node::composition::QueueNode;

use super::{TestResult, call, directory, open};

fn object(entries: Vec<(&str, Term)>) -> Term {
    Term::Map(
        entries
            .into_iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value))
            .collect(),
    )
}

/// One seeded Flow: id, type, partition, state, update time, priority.
type Seed = (String, &'static str, &'static str, &'static str, i64, i64);

fn create(node: &QueueNode, seed: &Seed) -> TestResult {
    let (id, flow_type, partition, state, now, priority) = seed;
    let command = flow::parse(
        "FLOW.CREATE",
        &object(vec![
            ("id", Term::text(id)),
            ("type", Term::text(flow_type)),
            ("partition_key", Term::text(partition)),
            ("state", Term::text(state)),
            ("now_ms", Term::Int(*now)),
            ("run_at_ms", Term::Int(*now)),
            ("priority", Term::Int(*priority)),
        ]),
    )?;
    call(|reply| node.execute(command, reply))??;
    Ok(())
}

fn query(node: &QueueNode, text: &str, cursor: Option<Term>) -> TestResult<Term> {
    let mut params = Vec::new();
    let text = match cursor {
        Some(cursor) => {
            params.push(("c", cursor));
            text.replace(" RETURN", " CURSOR @c RETURN")
        }
        None => text.to_owned(),
    };
    let command = flow::parse(
        "FLOW.QUERY",
        &object(vec![
            ("version", Term::text("FQL1")),
            ("query", Term::text(&text)),
            ("params", object(params)),
        ]),
    )?;
    Ok(call(|reply| node.execute(command, reply))??)
}

fn at(term: &Term, keys: &[&str]) -> Term {
    keys.iter().fold(term.clone(), |value, key| {
        value.get(key.as_bytes()).cloned().unwrap_or(Term::Nil)
    })
}

fn ids(result: &Term) -> Vec<String> {
    match result.get(b"records") {
        Some(Term::List(records)) => records
            .iter()
            .filter_map(|record| match record.get(b"id") {
                Some(Term::Bin(id)) => Some(String::from_utf8_lossy(id).into_owned()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// Every page of `text` (which ends in `LIMIT n RETURN RECORDS`), in turn.
fn pages(node: &QueueNode, text: &str) -> TestResult<Vec<String>> {
    let mut all = Vec::new();
    let mut cursor = None;
    for _ in 0..100 {
        let page = query(node, text, cursor.take())?;
        all.extend(ids(&page));
        match at(&page, &["page", "cursor"]) {
            Term::Nil => return Ok(all),
            next => cursor = Some(next),
        }
    }
    Err("the pages never ended".into())
}

/// The seeded ids `keep` selects, by update time (`descending` or not),
/// then by the SHA-256 of the id.
fn sorted(seeds: &[Seed], descending: bool, keep: impl Fn(&Seed) -> bool) -> Vec<String> {
    let mut kept: Vec<(i64, [u8; 32], String)> = seeds
        .iter()
        .filter(|seed| keep(seed))
        .map(|seed| {
            let time = if descending { -seed.4 } else { seed.4 };
            (
                time,
                Sha256::digest(seed.0.as_bytes()).into(),
                seed.0.clone(),
            )
        })
        .collect();
    kept.sort();
    kept.into_iter().map(|(_, _, id)| id).collect()
}

/// Thirty `tq` Flows in partition `p`, four to an update time, a third of
/// them waiting and half of priority 1; three `other` Flows beside them;
/// three `tq` Flows in partition `q`.
fn seeds() -> Vec<Seed> {
    let mut seeds: Vec<Seed> = (0_i64..30)
        .map(|index| {
            let state = if index % 3 == 0 { "waiting" } else { "ready" };
            (
                format!("r{index:02}"),
                "tq",
                "p",
                state,
                1_000 + index / 4,
                index % 2,
            )
        })
        .collect();
    for index in 0..3 {
        seeds.push((format!("o{index}"), "other", "p", "ready", 1_002, 0));
        seeds.push((format!("x{index}"), "tq", "q", "ready", 1_003, 0));
    }
    seeds
}

fn plan_order(node: &QueueNode, text: &str) -> TestResult<Term> {
    Ok(at(
        &query(node, &format!("EXPLAIN {text}"), None)?,
        &["plan", "order"],
    ))
}

#[test]
fn explain_names_the_order_a_query_runs_in() -> TestResult {
    let node = open(&directory("query-order-plan")?, 4)?;
    for seed in &seeds() {
        create(&node, seed)?;
    }
    let scope = "FROM runs WHERE partition_key = 'p' AND type = 'tq'";
    for (text, order) in [
        (
            format!("{scope} AND state = 'ready' ORDER BY updated_at_ms DESC LIMIT 2 RETURN RECORDS"),
            "native",
        ),
        (
            format!("{scope} ORDER BY updated_at_ms ASC LIMIT 2 RETURN RECORDS"),
            "native",
        ),
        (
            "FROM runs WHERE partition_key = 'p' ORDER BY updated_at_ms DESC LIMIT 2 RETURN RECORDS"
                .to_owned(),
            "native",
        ),
        (
            format!("{scope} ORDER BY priority ASC LIMIT 2 RETURN RECORDS"),
            "bounded_top_k",
        ),
        (
            format!("{scope} ORDER BY updated_at_ms DESC, created_at_ms DESC LIMIT 2 RETURN RECORDS"),
            "bounded_top_k",
        ),
        // An order field an equality fixes orders nothing.
        (
            format!(
                "{scope} AND priority = 1 ORDER BY priority ASC, updated_at_ms DESC LIMIT 2 RETURN RECORDS"
            ),
            "native",
        ),
        // So does an `IN` of one value, but not of two, nor one on another
        // field.
        (
            format!(
                "{scope} AND priority IN (1) ORDER BY priority ASC, updated_at_ms DESC LIMIT 2 RETURN RECORDS"
            ),
            "native",
        ),
        (
            format!(
                "{scope} AND priority IN (0, 1) ORDER BY priority ASC, updated_at_ms DESC LIMIT 2 RETURN RECORDS"
            ),
            "bounded_top_k",
        ),
        (
            format!(
                "{scope} AND state IN ('ready') ORDER BY priority ASC, updated_at_ms DESC LIMIT 2 RETURN RECORDS"
            ),
            "bounded_top_k",
        ),
        (format!("{scope} RETURN COUNT"), "none"),
    ] {
        assert_eq!(plan_order(&node, &text)?, Term::text(order), "{text}");
    }
    Ok(())
}

#[test]
fn a_page_in_update_order_reads_only_the_rows_it_returns() -> TestResult {
    let node = open(&directory("query-order-reads")?, 4)?;
    for index in 0..200 {
        create(
            &node,
            &(format!("n{index:03}"), "tq", "p", "ready", 1_000 + index, 0),
        )?;
    }
    let text = "FROM runs WHERE partition_key = 'p' AND type = 'tq' AND state = 'ready' ORDER BY updated_at_ms DESC LIMIT 2 RETURN RECORDS";
    let first = query(&node, text, None)?;
    assert_eq!(ids(&first), ["n199", "n198"]);
    // Two rows and the one that shows another page follows, each tested by
    // the three predicates.
    assert_eq!(at(&first, &["usage", "scanned_entries"]), Term::Int(3));
    assert_eq!(at(&first, &["usage", "residual_checks"]), Term::Int(9));
    let analyzed = query(&node, &format!("EXPLAIN ANALYZE {text}"), None)?;
    assert_eq!(at(&analyzed, &["actual", "scanned_entries"]), Term::Int(3));
    // A cursor seeks to its own row, which is passed over, then reads on.
    let second = query(&node, text, Some(at(&first, &["page", "cursor"])))?;
    assert_eq!(ids(&second), ["n197", "n196"]);
    assert_eq!(at(&second, &["usage", "scanned_entries"]), Term::Int(4));
    // The last page reads to the end of the set: its cursor row and its
    // hundred rows.
    let ascending = text.replace("DESC LIMIT 2", "ASC LIMIT 100");
    let half = query(&node, &ascending, None)?;
    let last = query(&node, &ascending, Some(at(&half, &["page", "cursor"])))?;
    assert_eq!(ids(&last).first().map(String::as_str), Some("n100"));
    assert_eq!(ids(&last).last().map(String::as_str), Some("n199"));
    assert_eq!(at(&last, &["usage", "scanned_entries"]), Term::Int(101));
    assert_eq!(at(&last, &["page", "has_more"]), Term::Bool(false));
    // A cursor finds the update time past an order field that `IS MISSING`
    // fixes (a Flow with no `max_active_ms`).
    let untimed = text.replace(
        "ORDER BY updated_at_ms DESC",
        "AND max_active_ms IS MISSING ORDER BY max_active_ms ASC, updated_at_ms DESC",
    );
    let first = query(&node, &untimed, None)?;
    assert_eq!(ids(&first), ["n199", "n198"]);
    let second = query(&node, &untimed, Some(at(&first, &["page", "cursor"])))?;
    assert_eq!(ids(&second), ["n197", "n196"]);
    assert_eq!(at(&second, &["usage", "scanned_entries"]), Term::Int(4));
    Ok(())
}

#[test]
fn pages_in_update_order_keep_the_sorted_order_across_ties() -> TestResult {
    let node = open(&directory("query-order-pages")?, 4)?;
    let seeds = seeds();
    for seed in &seeds {
        create(&node, seed)?;
    }
    let in_p = |seed: &Seed| seed.2 == "p";
    let tq = |seed: &Seed| in_p(seed) && seed.1 == "tq";
    let ready = |seed: &Seed| tq(seed) && seed.3 == "ready";
    let scope = "FROM runs WHERE partition_key = 'p'";
    let cases: Vec<(String, Vec<String>)> = vec![
        (
            format!("{scope} AND type = 'tq' AND state = 'ready' ORDER BY updated_at_ms DESC"),
            sorted(&seeds, true, ready),
        ),
        (
            format!("{scope} AND type = 'tq' AND state = 'ready' ORDER BY updated_at_ms ASC"),
            sorted(&seeds, false, ready),
        ),
        (
            format!(
                "{scope} AND type = 'tq' AND state IN ('ready', 'waiting') ORDER BY updated_at_ms DESC"
            ),
            sorted(&seeds, true, tq),
        ),
        (
            format!("{scope} ORDER BY updated_at_ms DESC"),
            sorted(&seeds, true, in_p),
        ),
        (
            format!("{scope} AND state = 'ready' ORDER BY updated_at_ms ASC"),
            sorted(&seeds, false, |seed| in_p(seed) && seed.3 == "ready"),
        ),
        (
            format!(
                "{scope} AND type = 'tq' AND state = 'ready' AND priority = 1 ORDER BY updated_at_ms DESC"
            ),
            sorted(&seeds, true, |seed| ready(seed) && seed.5 == 1),
        ),
        // A fixed order field first; then the same order by the top-k path,
        // as no seeded Flow was updated after it was created.
        (
            format!(
                "{scope} AND type = 'tq' AND priority = 1 ORDER BY priority DESC, updated_at_ms DESC"
            ),
            sorted(&seeds, true, |seed| tq(seed) && seed.5 == 1),
        ),
        (
            format!(
                "{scope} AND type = 'tq' AND state = 'ready' ORDER BY updated_at_ms DESC, created_at_ms DESC"
            ),
            sorted(&seeds, true, ready),
        ),
    ];
    for (text, expected) in cases {
        for limit in [3, 4, 100] {
            let paged = pages(&node, &format!("{text} LIMIT {limit} RETURN RECORDS"))?;
            assert_eq!(paged, expected, "{text} LIMIT {limit}");
        }
    }
    Ok(())
}

#[test]
fn updated_at_range_and_catalog_count_prune_without_scanning_cold_files() -> TestResult {
    let dir = directory("query-wave1-prune")?;
    let node = open(&dir, 4)?;
    for index in 0..40_i64 {
        create(
            &node,
            &(
                format!("f{index:02}"),
                "tq",
                "p",
                "completed",
                1_000 + index,
                0,
            ),
        )?;
    }
    // Remove the `.cold` files the completed Flows demote into, to prove
    // EXPLAIN and catalog/updated_at COUNT never read disk. A file appears
    // before the shard applies the writer's answer (at the end of a later
    // round), so the Flows are surely on disk only once a point read fails;
    // until then, remove any file written since (a fixed wait raced a slow
    // fsync on a loaded Linux runner).
    let cold_dir = dir.join("cold");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let point = "FROM runs WHERE partition_key = 'p' AND run_id = 'f00' RETURN RECORD";
    let mut removed = 0;
    loop {
        removed += remove_cold_files(&cold_dir)?;
        if removed > 0 && query(&node, point, None).is_err() {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "flows never cooled");
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let planned = query(
        &node,
        "EXPLAIN FROM runs WHERE partition_key = 'p' AND type = 'tq' AND state = 'completed' ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS",
        None,
    )?;
    assert_eq!(at(&planned, &["status"]), Term::text("planned"));
    let full_count = query(
        &node,
        "FROM runs WHERE partition_key = 'p' AND type = 'tq' AND state = 'completed' RETURN COUNT",
        None,
    )?;
    assert_eq!(at(&full_count, &["result", "value"]), Term::Int(40));
    let ranged_count = query(
        &node,
        "FROM runs WHERE partition_key = 'p' AND type = 'tq' AND state = 'completed' AND updated_at_ms FROM 1010 TO 1020 RETURN COUNT",
        None,
    )?;
    assert_eq!(at(&ranged_count, &["result", "value"]), Term::Int(10));
    assert_eq!(
        at(&ranged_count, &["usage", "scanned_entries"]),
        Term::Int(10)
    );
    let empty_count = query(
        &node,
        "FROM runs WHERE partition_key = 'p' AND type = 'tq' AND state = 'completed' AND updated_at_ms FROM 1010 TO 1010 RETURN COUNT",
        None,
    )?;
    assert_eq!(at(&empty_count, &["result", "value"]), Term::Int(0));
    // Prove the cold files really were removed and Point reads fail cleanly.
    let point = query(
        &node,
        "FROM runs WHERE partition_key = 'p' AND run_id = 'f00' RETURN RECORD",
        None,
    );
    assert!(point.is_err(), "point read must fail once .cold is gone");
    Ok(())
}

/// Removes the `.cold` files in `dir` (none yet when it does not exist);
/// returns how many.
fn remove_cold_files(dir: &std::path::Path) -> TestResult<usize> {
    let mut removed = 0;
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Ok(0);
    };
    for entry in entries {
        let path = entry?.path();
        if path.extension().is_some_and(|ext| ext == "cold") {
            std::fs::remove_file(path)?;
            removed += 1;
        }
    }
    Ok(removed)
}

#[test]
fn updated_at_window_prunes_walk_and_run_id_in_probes_directly() -> TestResult {
    let node = open(&directory("query-wave1-window")?, 4)?;
    for index in 0..100_i64 {
        create(
            &node,
            &(format!("r{index:03}"), "tq", "p", "ready", 2_000 + index, 0),
        )?;
    }
    let window = query(
        &node,
        "FROM runs WHERE partition_key = 'p' AND type = 'tq' AND state = 'ready' AND updated_at_ms FROM 2020 TO 2025 ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS",
        None,
    )?;
    assert_eq!(ids(&window), ["r024", "r023", "r022", "r021", "r020"]);
    assert_eq!(at(&window, &["usage", "scanned_entries"]), Term::Int(5));

    let by_ids = query(
        &node,
        "FROM runs WHERE partition_key = 'p' AND run_id IN ('r005', 'r090', 'missing') ORDER BY updated_at_ms ASC LIMIT 10 RETURN RECORDS",
        None,
    )?;
    assert_eq!(ids(&by_ids), ["r005", "r090"]);
    assert_eq!(at(&by_ids, &["usage", "scanned_entries"]), Term::Int(2));
    Ok(())
}
