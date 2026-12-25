//! A limit with every place in use, one of them by a Flow whose worker is gone
//! (ADR-014 step 15d): the next claim has that place, and the worker, if it was
//! only slow, goes on while there is another.

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{QueueService, ServiceError};
use wf_node::composition::QueueNode;

use super::{TestResult, call, directory, open};

const SCOPE: &str = "lost";

fn map(entries: &[(&str, Term)]) -> Term {
    Term::Map(
        entries
            .iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
            .collect(),
    )
}

fn try_run(
    node: &QueueNode,
    name: &str,
    entries: &[(&str, Term)],
) -> TestResult<Result<Term, ServiceError>> {
    let command = flow::parse(name, &map(entries))?;
    call(|reply| node.execute(command, reply))
}

fn run(node: &QueueNode, name: &str, entries: &[(&str, Term)]) -> TestResult<Term> {
    Ok(try_run(node, name, entries)??)
}

/// A node whose limit has `places`, and Flows with these ids and priorities.
fn limited(tag: &str, places: i64, ids: &[(&str, i64)]) -> TestResult<QueueNode> {
    let node = open(&directory(tag)?, 4)?;
    let lease = [
        ("scope", Term::text(SCOPE)),
        ("shard_id", Term::Int(0)),
        ("amount", Term::Int(places)),
        ("limit", Term::Int(places)),
        ("ttl_ms", Term::Int(900_000)),
        ("now_ms", Term::Int(1_000)),
    ];
    run(&node, "FLOW.LIMIT.LEASE", &lease)?;
    for (id, priority) in ids {
        create(&node, id, *priority)?;
    }
    Ok(node)
}

fn create(node: &QueueNode, id: &str, priority: i64) -> TestResult {
    let create = [
        ("id", Term::text(id)),
        ("type", Term::text("t")),
        ("partition_key", Term::text("p")),
        ("priority", Term::Int(priority)),
        ("now_ms", Term::Int(1_000)),
    ];
    run(node, "FLOW.CREATE", &create)?;
    Ok(())
}

/// A Flow's id, and what its worker names it with.
type Job = (String, Vec<(&'static str, Term)>);

/// Claims one Flow at `now` for `lease_ms`, under the limit.
fn claim(node: &QueueNode, now: i64, lease_ms: i64) -> TestResult<Result<Vec<Job>, ServiceError>> {
    let options = map(&[
        ("type", Term::text("t")),
        ("partition_key", Term::text("p")),
        ("worker", Term::text(&format!("w{now}"))),
        ("lease_ms", Term::Int(lease_ms)),
        ("limit", Term::Int(1)),
        ("now_ms", Term::Int(now)),
        ("governance_limit_scope", Term::text(SCOPE)),
        ("governance_shard_id", Term::Int(0)),
    ]);
    claim_with(node, &options)
}

fn claim_with(node: &QueueNode, options: &Term) -> TestResult<Result<Vec<Job>, ServiceError>> {
    let request = flow::claim::parse("FLOW.CLAIM_DUE", options)?.request;
    let claimed = call(|reply| node.claim(request, reply))?;
    Ok(claimed.map(|flows| {
        flows
            .into_iter()
            .map(|flow| {
                let id = String::from_utf8_lossy(&flow.id).into_owned();
                let fence = i64::try_from(flow.fence).unwrap_or(-1);
                let held = vec![
                    ("id", Term::text(&id)),
                    ("partition_key", Term::text("p")),
                    ("lease_token", Term::Bin(flow.lease_token)),
                    ("fencing_token", Term::Int(fence)),
                ];
                (id, held)
            })
            .collect()
    }))
}

/// The one Flow a claim at `now` takes.
fn take(node: &QueueNode, now: i64, lease_ms: i64) -> TestResult<Job> {
    let mut jobs = claim(node, now, lease_ms)?.map_err(|error| format!("at {now}: {error:?}"))?;
    Ok(jobs.pop().ok_or(format!("nothing claimed at {now}"))?)
}

/// The places left and in use, once releases have landed.
fn places(node: &QueueNode) -> TestResult<(Term, Term)> {
    std::thread::sleep(std::time::Duration::from_millis(50));
    let get = [("scope", Term::text(SCOPE)), ("now_ms", Term::Int(1_500))];
    let owner = run(node, "FLOW.LIMIT.GET", &get)?;
    let lease = owner.get(b"leases").and_then(|leases| leases.get(b"0"));
    let field = |key: &[u8]| lease.and_then(|lease| lease.get(key)).cloned();
    Ok((
        field(b"available").unwrap_or(Term::Nil),
        field(b"in_use").unwrap_or(Term::Nil),
    ))
}

/// The worker of `held` keeps it for a second more at `now`.
fn extend(node: &QueueNode, held: &Job, now: i64) -> TestResult<Result<Term, ServiceError>> {
    let mut entries = held.1.clone();
    entries.push(("lease_ms", Term::Int(1_000)));
    entries.push(("now_ms", Term::Int(now)));
    try_run(node, "FLOW.EXTEND_LEASE", &entries)
}

fn complete(node: &QueueNode, held: &Job, now: i64) -> TestResult {
    let mut entries = held.1.clone();
    entries.push(("now_ms", Term::Int(now)));
    run(node, "FLOW.COMPLETE", &entries)?;
    Ok(())
}

#[test]
fn a_full_limit_hands_out_a_flow_whose_worker_is_gone() -> TestResult {
    let node = limited("limit-lost", 2, &[("short", 2), ("long", 1)])?;
    assert_eq!(take(&node, 1_001, 1_000)?.0, "short");
    assert_eq!(take(&node, 1_002, 600_000)?.0, "long");
    // Both run, so a third claim is refused nothing yet: there is no work left.
    assert!(claim(&node, 1_500, 1_000)?.is_ok_and(|jobs| jobs.is_empty()));
    // The first worker's lease ended at 2001. The other runs on.
    let again = take(&node, 3_000, 1_000)?;
    assert_eq!(again.0, "short");
    assert_eq!(places(&node)?, (Term::Int(0), Term::Int(2)));
    complete(&node, &again, 3_100)?;
    assert_eq!(places(&node)?, (Term::Int(1), Term::Int(1)));
    Ok(())
}

#[test]
fn the_place_of_a_lost_flow_serves_another_one() -> TestResult {
    let node = limited("limit-lost-other", 1, &[("lost", 0)])?;
    let lost = take(&node, 1_001, 1_000)?;
    create(&node, "urgent", 2)?;
    // While its lease lasts, the limit holds.
    assert!(claim(&node, 1_900, 1_000)?.is_err());
    let urgent = take(&node, 3_000, 1_000)?;
    assert_eq!(urgent.0, "urgent");
    assert_eq!(places(&node)?, (Term::Int(0), Term::Int(1)));
    // It is given back once: nothing is left, so the next claim is refused.
    assert!(claim(&node, 3_001, 1_000)?.is_err());
    // The late worker has no place to go on in, and gives none back twice.
    assert!(extend(&node, &lost, 3_010)?.is_err());
    complete(&node, &lost, 3_020)?;
    assert_eq!(places(&node)?, (Term::Int(0), Term::Int(1)));
    Ok(())
}

#[test]
fn a_late_worker_goes_on_in_another_place() -> TestResult {
    let node = limited("limit-lost-late", 1, &[("late", 0)])?;
    let late = take(&node, 1_001, 1_000)?;
    create(&node, "urgent", 2)?;
    let urgent = take(&node, 3_000, 1_000)?;
    assert_eq!(urgent.0, "urgent");
    complete(&node, &urgent, 3_100)?;
    assert_eq!(places(&node)?, (Term::Int(1), Term::Int(0)));
    // The place is free again: the late worker takes it, and it is counted.
    assert!(extend(&node, &late, 3_200)?.is_ok());
    assert_eq!(places(&node)?, (Term::Int(0), Term::Int(1)));
    create(&node, "next", 2)?;
    assert!(claim(&node, 3_300, 1_000)?.is_err());
    // It may extend again, and holds its place until it is done.
    assert!(extend(&node, &late, 3_400)?.is_ok());
    assert_eq!(places(&node)?, (Term::Int(0), Term::Int(1)));
    complete(&node, &late, 3_500)?;
    assert_eq!(places(&node)?, (Term::Int(1), Term::Int(0)));
    // Lost again, it is given back again.
    let next = take(&node, 3_600, 1_000)?;
    create(&node, "last", 2)?;
    assert_eq!(take(&node, 9_000, 1_000)?.0, "last");
    assert!(extend(&node, &next, 9_001)?.is_err());
    Ok(())
}

/// A worker that is late, but whose place nobody asked for, keeps it.
#[test]
fn a_late_worker_keeps_a_place_nobody_took() -> TestResult {
    let node = limited("limit-lost-kept", 2, &[("late", 0)])?;
    let late = take(&node, 1_001, 1_000)?;
    assert!(extend(&node, &late, 5_000)?.is_ok());
    assert_eq!(places(&node)?, (Term::Int(1), Term::Int(1)));
    complete(&node, &late, 5_100)?;
    assert_eq!(places(&node)?, (Term::Int(2), Term::Int(0)));
    Ok(())
}

/// A node that stops, or is killed, may have spent places it had not handed out:
/// kept for later claims, or for a claim that never got its Flow.
#[test]
fn places_no_flow_holds_are_free_once_the_node_is_open_again() -> TestResult {
    let path = directory("limit-lost-restart")?;
    let rule = map(&[
        ("limit", Term::Int(4)),
        ("enforcement", Term::text("approximate_global")),
    ]);
    let governance = map(&[("limits", map(&[("running", rule)]))]);
    let states = map(&[("queued", map(&[("governance", governance)]))]);
    let claims = |node: &QueueNode| -> TestResult<bool> {
        let options = map(&[
            ("type", Term::text("t")),
            ("partition_key", Term::text("p")),
            ("worker", Term::text("w")),
            ("lease_ms", Term::Int(600_000)),
            ("limit", Term::Int(1)),
        ]);
        let request = flow::claim::parse("FLOW.CLAIM_DUE", &options)?.request;
        let claimed = call(|reply| node.claim(request, reply))?;
        Ok(claimed.is_ok_and(|flows| flows.len() == 1))
    };
    let node = open(&path, 4)?;
    let set = [("type", Term::text("t")), ("states", states)];
    run(&node, "FLOW.POLICY.SET", &set)?;
    for id in ["1", "2", "3", "4", "5"] {
        create(&node, id, 0)?;
    }
    // The first claim spends all four, and leaves three for later.
    assert!(claims(&node)?);
    drop(node);
    let node = open(&path, 4)?;
    for running in 1..4 {
        assert!(claims(&node)?, "{running} ran, of four");
    }
    assert!(!claims(&node)?, "four run");
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

/// Taking the next step holds the Flow for longer, as extending its lease does,
/// so the limit counts it for as long.
#[test]
fn a_flow_that_goes_on_to_its_next_step_keeps_its_place() -> TestResult {
    let path = directory("limit-lost-steps")?;
    let node = open(&path, 4)?;
    let rule = map(&[("limit", Term::Int(1))]);
    let governance = map(&[("limits", map(&[("running", rule)]))]);
    let states = map(&[("queued", map(&[("governance", governance)]))]);
    let set = [("type", Term::text("t")), ("states", states)];
    run(&node, "FLOW.POLICY.SET", &set)?;
    create(&node, "first", 2)?;
    create(&node, "second", 0)?;
    let claim = |now: i64| -> TestResult<Result<Vec<Job>, ServiceError>> {
        let options = map(&[
            ("type", Term::text("t")),
            ("state", Term::text("queued")),
            ("partition_key", Term::text("p")),
            ("worker", Term::text("w")),
            ("lease_ms", Term::Int(1_000)),
            ("limit", Term::Int(1)),
            ("now_ms", Term::Int(now)),
        ]);
        claim_with(&node, &options)
    };
    let step = |held: &Job, from: &str, to: &str, now: i64| {
        let mut entries = held.1.clone();
        entries.push(("from_state", Term::text(from)));
        entries.push(("to_state", Term::text(to)));
        entries.push(("lease_ms", Term::Int(1_000)));
        entries.push(("now_ms", Term::Int(now)));
        try_run(&node, "FLOW.STEP_CONTINUE", &entries)
    };
    let mut first = claim(1_001)??.pop().ok_or("nothing claimed")?;
    assert_eq!(first.0, "first");
    // It would have run until 2001, and now runs until 2900.
    let next = step(&first, "queued", "cut", 1_900)??;
    let field = |key: &[u8]| next.get(key).cloned().ok_or("the step's tokens");
    first.1.retain(|(key, _)| !key.ends_with("_token"));
    first.1.push(("lease_token", field(b"lease_token")?));
    first.1.push(("fencing_token", field(b"fencing_token")?));
    assert!(claim(2_100)?.is_err(), "two run under a limit of one");
    // Its lease ends, and the other one has the place: a late step is refused.
    let second = claim(3_000)??.pop().ok_or("nothing claimed")?;
    assert_eq!(second.0, "second");
    assert!(step(&first, "cut", "sewn", 3_100)?.is_err());
    complete(&node, &second, 3_200)?;
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert!(step(&first, "cut", "sewn", 3_300)?.is_ok());
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}
