//! Lifecycle mutations and their batches (ADR-014 step 3): the domain
//! decides each change, the record's other fields follow Elixir, and a batch
//! that is not independent changes nothing unless every item succeeds.

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::ServiceError;
use wf_node::composition::QueueNode;

use super::{TestResult, call, directory, open};

fn options(entries: &[(&str, Term)]) -> Term {
    Term::Map(
        entries
            .iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
            .collect(),
    )
}

fn text(value: &str) -> Term {
    Term::text(value)
}

fn run(
    node: &QueueNode,
    name: &str,
    entries: &[(&str, Term)],
) -> TestResult<Result<Term, ServiceError>> {
    let command = flow::parse(name, &options(entries))?;
    call(|reply| node.execute(command, reply))
}

fn field(record: &Term, key: &str) -> Term {
    record.get(key.as_bytes()).cloned().unwrap_or(Term::Nil)
}

/// Creates Flows in partition `p` and claims them all at 1001 by `w1`.
fn claimed(node: &QueueNode, ids: &[&str]) -> TestResult {
    for id in ids {
        run(
            node,
            "FLOW.CREATE",
            &[
                ("id", text(id)),
                ("type", text("t")),
                ("now_ms", Term::Int(1_000)),
                ("run_at_ms", Term::Int(999)),
                ("partition_key", text("p")),
                ("payload", text("pay")),
            ],
        )??;
    }
    assert_eq!(claim_due(node, 1_001)?, ids.len());
    Ok(())
}

/// Claims every Flow of partition `p` due at `now` for `w1`; how many.
fn claim_due(node: &QueueNode, now: i64) -> TestResult<usize> {
    let claim = flow::claim::parse(
        "FLOW.CLAIM_DUE",
        &options(&[
            ("type", text("t")),
            ("worker", text("w1")),
            ("now_ms", Term::Int(now)),
            ("limit", Term::Int(10)),
            ("partition_key", text("p")),
        ]),
    )?;
    let claimed = call(|reply| {
        wf_application::commands::queue::QueueService::claim(node, claim.request, reply);
    })??;
    Ok(claimed.len())
}

fn get(node: &QueueNode, id: &str) -> TestResult<Term> {
    Ok(run(
        node,
        "FLOW.GET",
        &[("id", text(id)), ("partition_key", text("p"))],
    )??)
}

fn guard(id: &str, token: &str, fence: i64, now: i64) -> Vec<(&'static str, Term)> {
    vec![
        ("id", text(id)),
        ("partition_key", text("p")),
        ("lease_token", text(token)),
        ("fencing_token", Term::Int(fence)),
        ("now_ms", Term::Int(now)),
    ]
}

#[test]
fn a_flow_moves_through_every_lifecycle_mutation() -> TestResult {
    let path = directory("flow-mutate")?;
    let node = open(&path, 4)?;
    claimed(&node, &["a"])?;
    let mut transition = guard("a", "w1:1001:1", 1, 1_002);
    transition.extend([
        ("from_state", text("running")),
        ("to_state", text("waiting")),
        ("run_at_ms", Term::Int(1_002)),
        ("attributes_merge", options(&[("k", text("v"))])),
        ("priority", Term::Int(1)),
    ]);
    assert_eq!(run(&node, "FLOW.TRANSITION", &transition)??, text("OK"));
    let record = get(&node, "a")?;
    assert_eq!(field(&record, "state"), text("waiting"));
    assert_eq!(field(&record, "lease_token"), Term::Nil);
    assert_eq!(field(&record, "priority"), Term::Int(1));
    assert_eq!(field(&record, "attributes"), options(&[("k", text("v"))]));

    let mut extend = guard("a", "w1:1001:1", 1, 1_003);
    extend.push(("lease_ms", Term::Int(60_000)));
    // The lease was released by the transition.
    assert_eq!(
        run(&node, "FLOW.EXTEND_LEASE", &extend)?,
        Err(ServiceError::Domain(
            wf_domain::value::DomainError::StaleLease
        ))
    );

    let mut cancel = guard("a", "w1:1001:1", 1, 1_100);
    cancel.retain(|(key, _)| *key != "lease_token");
    cancel.push(("reason", text("stop")));
    assert_eq!(run(&node, "FLOW.CANCEL", &cancel)??, text("OK"));
    let record = get(&node, "a")?;
    assert_eq!(field(&record, "state"), text("cancelled"));
    // The reason is stored as the error, referenced at the version that wrote it.
    assert_eq!(field(&record, "version"), Term::Int(4));
    assert!(matches!(field(&record, "error_ref"), Term::Bin(name) if name.ends_with(b":v:e:a:4")));
    assert!(matches!(
        field(&record, "terminal_retention_until_ms"),
        Term::Int(_)
    ));
    Ok(())
}

#[test]
fn step_continue_and_retry_keep_elixir_tokens_and_timing() -> TestResult {
    let path = directory("flow-step")?;
    let node = open(&path, 4)?;
    claimed(&node, &["a"])?;
    let mut step = guard("a", "w1:1001:1", 1, 1_006);
    step.extend([("from_state", text("queued")), ("to_state", text("step2"))]);
    let record = run(&node, "FLOW.STEP_CONTINUE", &step)??;
    assert_eq!(field(&record, "lease_token"), text("w1:1006:2"));
    assert_eq!(field(&record, "fencing_token"), Term::Int(2));
    assert_eq!(field(&record, "run_state"), text("step2"));
    let mut retry = guard("a", "w1:1006:2", 2, 1_007);
    retry.extend([("run_at_ms", Term::Int(5_000)), ("error", text("boom"))]);
    assert_eq!(run(&node, "FLOW.RETRY", &retry)??, text("OK"));
    let record = get(&node, "a")?;
    assert_eq!(field(&record, "state"), text("step2"));
    assert_eq!(field(&record, "attempts"), Term::Int(1));
    assert_eq!(field(&record, "next_run_at_ms"), Term::Int(5_000));
    Ok(())
}

#[test]
fn a_dependent_batch_is_all_or_nothing_and_an_independent_one_is_not() -> TestResult {
    let path = directory("flow-many")?;
    let node = open(&path, 4)?;
    claimed(&node, &["a", "b"])?;
    let item = |id: &str, token: &str, fence: i64| {
        Term::List(vec![text(id), text(token), Term::Int(fence)])
    };
    let batch = |independent: bool| {
        vec![
            ("partition_key", text("p")),
            ("now_ms", Term::Int(1_002)),
            ("run_at_ms", Term::Int(5_000)),
            ("independent", Term::Bool(independent)),
            (
                "items",
                Term::List(vec![item("a", "w1:1001:1", 1), item("b", "w1:1:9", 9)]),
            ),
        ]
    };
    assert_eq!(
        run(&node, "FLOW.RETRY_MANY", &batch(false))?,
        Err(ServiceError::Domain(
            wf_domain::value::DomainError::StaleLease
        ))
    );
    assert_eq!(field(&get(&node, "a")?, "state"), text("running"));
    assert_eq!(
        run(&node, "FLOW.RETRY_MANY", &batch(true))??,
        Term::List(vec![
            text("ok"),
            Term::List(vec![text("error"), text("ERR stale flow lease")]),
        ])
    );
    assert_eq!(field(&get(&node, "a")?, "state"), text("queued"));
    drop(node);
    // The independent batch's change survives a restart.
    let node = open(&path, 2)?;
    assert_eq!(field(&get(&node, "a")?, "attempts"), Term::Int(1));
    Ok(())
}

fn history(node: &QueueNode, extra: &[(&str, Term)]) -> TestResult<Vec<(Term, Term)>> {
    let mut entries = vec![("id", text("a")), ("partition_key", text("p"))];
    entries.extend(extra.iter().cloned());
    let Term::List(events) = run(node, "FLOW.HISTORY", &entries)?? else {
        return Err("history is not a list".into());
    };
    Ok(events
        .into_iter()
        .filter_map(|event| match event {
            Term::List(mut parts) if parts.len() == 2 => {
                let fields = parts.pop()?;
                Some((parts.pop()?, fields))
            }
            _ => None,
        })
        .collect())
}

#[test]
fn history_keeps_one_event_per_version_across_replay_and_snapshots() -> TestResult {
    let path = directory("flow-history")?;
    {
        let node = open(&path, 4)?;
        claimed(&node, &["a"])?;
        let mut retry = guard("a", "w1:1001:1", 1, 1_005);
        retry.push(("run_at_ms", Term::Int(1_006)));
        run(&node, "FLOW.RETRY", &retry)??;
        node.snapshot()?;
        let mut cancel = guard("a", "w1:1001:1", 1, 1_010);
        cancel.retain(|(key, _)| *key != "lease_token");
        run(&node, "FLOW.CANCEL", &cancel)??;
    }
    let node = open(&path, 3)?;
    let events = history(&node, &[])?;
    let ids: Vec<Term> = events.iter().map(|(id, _)| id.clone()).collect();
    assert_eq!(
        ids,
        vec![
            text("1000-1"),
            text("1001-2"),
            text("1005-3"),
            text("1010-4")
        ]
    );
    let names: Vec<Term> = events
        .iter()
        .map(|(_, fields)| field(fields, "event"))
        .collect();
    assert_eq!(
        names,
        vec![
            text("created"),
            text("claimed"),
            text("retry"),
            text("cancelled")
        ]
    );
    let (_, retry) = &events[2];
    assert_eq!(field(retry, "retry_decision"), text("scheduled"));
    assert_eq!(field(retry, "retry_next_run_at_ms"), text("1006"));
    assert_eq!(field(retry, "retry_backoff_kind"), text("exponential"));
    assert_eq!(field(retry, "lease_owner"), text(""));
    // The newest two, in order; newest first with rev; filters by event and
    // worker.
    let last_two = history(&node, &[("count", Term::Int(2))])?;
    assert_eq!(
        last_two.first().map(|(id, _)| id.clone()),
        Some(text("1005-3"))
    );
    let reversed = history(&node, &[("rev", Term::Bool(true)), ("count", Term::Int(1))])?;
    assert_eq!(
        reversed.first().map(|(id, _)| id.clone()),
        Some(text("1010-4"))
    );
    assert_eq!(history(&node, &[("event", text("claimed"))])?.len(), 1);
    assert_eq!(history(&node, &[("worker", text("w1"))])?.len(), 1);
    assert_eq!(
        run(&node, "FLOW.HISTORY", &[("id", text("missing"))])??,
        Term::List(Vec::new())
    );
    Ok(())
}

/// The text of the value `FLOW.GET` names in `reference`.
fn value_of(node: &QueueNode, reference: Term) -> TestResult<Term> {
    let values = run(
        node,
        "FLOW.VALUE.MGET",
        &[("refs", Term::List(vec![reference]))],
    )??;
    let Term::List(mut found) = values else {
        return Err("values are not a list".into());
    };
    found.pop().ok_or_else(|| "no value".into())
}

/// A Flow retried with an error and claimed again: version 4, fence 2, the
/// error written by version 3.
fn retried_and_reclaimed(node: &QueueNode, ids: &[&str]) -> TestResult {
    claimed(node, ids)?;
    for id in ids {
        let mut retry = guard(id, "w1:1001:1", 1, 1_002);
        retry.extend([("run_at_ms", Term::Int(1_003)), ("error", text("boom"))]);
        assert_eq!(run(node, "FLOW.RETRY", &retry)??, text("OK"));
    }
    assert_eq!(claim_due(node, 1_003)?, ids.len());
    Ok(())
}

fn assert_leased_with_error(node: &QueueNode, id: &str) -> TestResult {
    let record = get(node, id)?;
    assert_eq!(field(&record, "state"), text("running"));
    assert_eq!(field(&record, "lease_token"), text("w1:1003:2"));
    assert_eq!(field(&record, "fencing_token"), Term::Int(2));
    assert_eq!(field(&record, "version"), Term::Int(4));
    assert_eq!(field(&record, "attempts"), Term::Int(1));
    let error = field(&record, "error_ref");
    assert!(
        matches!(&error, Term::Bin(name) if name.ends_with(b":v:e:a:3")),
        "{error:?}"
    );
    assert_eq!(value_of(node, error)?, text("boom"));
    Ok(())
}

/// A retry's error and a later result both stay on the Flow: leased with
/// an error across a snapshot and restart, then completed, across a replay
/// of the log and across another snapshot.
#[test]
fn a_retry_error_and_a_later_result_both_survive_snapshot_and_restart() -> TestResult {
    let path = directory("flow-error-result")?;
    {
        let node = open(&path, 4)?;
        retried_and_reclaimed(&node, &["a"])?;
        assert_leased_with_error(&node, "a")?;
        node.snapshot()?;
    }
    {
        let node = open(&path, 3)?;
        assert_leased_with_error(&node, "a")?;
        let mut complete = guard("a", "w1:1003:2", 2, 1_010);
        complete.push(("result", text("done")));
        assert_eq!(run(&node, "FLOW.COMPLETE", &complete)??, text("OK"));
    }
    for restarts in 0..2 {
        let node = open(&path, 2)?;
        let record = get(&node, "a")?;
        assert_eq!(field(&record, "state"), text("completed"), "{restarts}");
        assert_eq!(field(&record, "lease_token"), Term::Nil);
        assert_eq!(field(&record, "fencing_token"), Term::Int(2));
        assert_eq!(field(&record, "version"), Term::Int(5));
        let (error, result) = (field(&record, "error_ref"), field(&record, "result_ref"));
        assert!(
            matches!(&error, Term::Bin(name) if name.ends_with(b":v:e:a:3")),
            "{error:?}"
        );
        assert!(
            matches!(&result, Term::Bin(name) if name.ends_with(b":v:r:a:5")),
            "{result:?}"
        );
        assert_eq!(value_of(&node, error)?, text("boom"));
        assert_eq!(value_of(&node, result)?, text("done"));
        // The second pass starts from a snapshot of the completed Flow.
        node.snapshot()?;
    }
    Ok(())
}

/// A dependent batch that fails puts every Flow it touched back exactly:
/// the lease token, fence and error a leased Flow had before.
#[test]
fn a_rolled_back_batch_restores_the_exact_lease_and_error() -> TestResult {
    let path = directory("flow-rollback-lease")?;
    let node = open(&path, 4)?;
    retried_and_reclaimed(&node, &["a", "b"])?;
    let item = |id: &str, token: &str, fence: i64| {
        Term::List(vec![text(id), text(token), Term::Int(fence)])
    };
    let items = Term::List(vec![item("a", "w1:1003:2", 2), item("b", "w1:1:9", 9)]);
    let stale = run(
        &node,
        "FLOW.RETRY_MANY",
        &[
            ("partition_key", text("p")),
            ("now_ms", Term::Int(1_004)),
            ("run_at_ms", Term::Int(5_000)),
            ("error", text("again")),
            ("independent", Term::Bool(false)),
            ("items", items),
        ],
    )?;
    assert_eq!(
        stale,
        Err(ServiceError::Domain(
            wf_domain::value::DomainError::StaleLease
        ))
    );
    assert_leased_with_error(&node, "a")?;
    drop(node);
    assert_leased_with_error(&open(&path, 2)?, "a")?;
    Ok(())
}
