//! Flows and changes too large for the log (ADR-055). A change is one record
//! of the log, and most changes log their Flow whole, so a Flow can grow until
//! its next record does not fit: the shard then refused every command until a
//! restart. What would grow a Flow past the limit is refused instead and
//! changes nothing, what a client cannot refuse (a closed parent's children)
//! is logged in parts, and the shard goes on. A finished Flow whose replaced
//! values take more than the limit keeps them where they are on disk.

use std::path::Path;
use std::time::Duration;

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{ClaimFlows, QueueService, ServiceError};
use wf_node::composition::{QueueNode, QueueNodeConfig};

use super::kept_on_disk::{cold_bytes, wait_for_cold};
use super::{TestResult, call, claim_request, complete, completion, directory, open_with};

/// The largest record of these nodes' logs: the default is 32 MiB.
const RECORD: usize = 1024 * 1024;
/// A value several of which fit one record.
const VALUE: usize = 100_000;

fn config() -> QueueNodeConfig {
    let mut config = QueueNodeConfig {
        shards: 2,
        snapshot_segments: 0,
        kept_memory_bytes: 0,
        value_disk_after: Duration::ZERO,
        ..QueueNodeConfig::default()
    };
    config.log.max_record_bytes = RECORD;
    config
}

fn text(value: &str) -> Term {
    Term::text(value)
}

/// `length` bytes that name `tag`.
fn bytes(tag: &str, length: usize) -> Term {
    let mut bytes = format!("{tag}:").into_bytes().repeat(length / tag.len());
    bytes.truncate(length);
    Term::Bin(bytes)
}

fn map(entries: &[(&str, Term)]) -> Term {
    Term::Map(
        entries
            .iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
            .collect(),
    )
}

fn run(
    node: &QueueNode,
    name: &str,
    entries: &[(&str, Term)],
) -> TestResult<Result<Term, ServiceError>> {
    let command = flow::parse(name, &map(entries))?;
    call(|reply| node.execute(command, reply))
}

fn field(term: &Term, key: &str) -> Term {
    term.get(key.as_bytes()).cloned().unwrap_or(Term::Nil)
}

fn create(node: &QueueNode, id: &str) -> TestResult {
    let entries = [
        ("id", text(id)),
        ("type", text("large")),
        ("state", text("queued")),
        ("partition_key", text("p")),
    ];
    run(node, "FLOW.CREATE", &entries)??;
    Ok(())
}

fn get(node: &QueueNode, id: &str) -> TestResult<Term> {
    let entries = [
        ("id", text(id)),
        ("partition_key", text("p")),
        ("full", Term::Bool(true)),
    ];
    Ok(run(node, "FLOW.GET", &entries)??)
}

fn state(node: &QueueNode, id: &str) -> TestResult<Term> {
    Ok(field(&get(node, id)?, "state"))
}

/// Claims `id`, the one due Flow: its lease and fence as options.
fn claimed(node: &QueueNode, id: &str) -> TestResult<Vec<(&'static str, Term)>> {
    let request = ClaimFlows {
        flow_type: b"large".to_vec(),
        partitions: Some(vec![b"p".to_vec()]),
        lease_ms: 600_000,
        ..claim_request(1)
    };
    let mut jobs = call(|reply| node.claim(request, reply))??;
    let job = jobs.pop().ok_or("nothing to claim")?;
    assert_eq!(job.id, id.as_bytes());
    Ok(vec![
        ("id", text(id)),
        ("partition_key", text("p")),
        ("lease_token", Term::Bin(job.lease_token)),
        ("fencing_token", Term::Int(i64::try_from(job.fence)?)),
    ])
}

fn with(
    lease: &[(&'static str, Term)],
    more: &[(&'static str, Term)],
) -> Vec<(&'static str, Term)> {
    [lease, more].concat()
}

fn put(
    node: &QueueNode,
    id: &str,
    name: &str,
    value: Term,
) -> TestResult<Result<Term, ServiceError>> {
    let entries = [
        ("value", value),
        ("partition_key", text("p")),
        ("owner_flow_id", text(id)),
        ("name", text(name)),
        ("override", Term::Bool(true)),
    ];
    run(node, "FLOW.VALUE.PUT", &entries)
}

/// Runs `change` for 0, 1, 2 and so on until it is refused as too large; how
/// many were taken.
fn until_too_large(
    mut change: impl FnMut(usize) -> TestResult<Result<Term, ServiceError>>,
) -> TestResult<usize> {
    for taken in 0..200 {
        match change(taken)? {
            Ok(_) => {}
            Err(error) if error.to_string().starts_with("ERR flow is too large: ") => {
                return Ok(taken);
            }
            Err(error) => return Err(format!("change {taken} was refused: {error}").into()),
        }
    }
    Err("nothing was refused".into())
}

fn too_large(outcome: Result<Term, ServiceError>, what: &str) -> TestResult {
    match outcome {
        Err(error) if error.to_string().starts_with(what) => Ok(()),
        other => Err(format!("expected {what:?}, got {other:?}").into()),
    }
}

/// The shard of partition `p` takes work, and still does once reopened.
fn goes_on(path: &Path, node: QueueNode, id: &str, expected: &Term) -> TestResult<QueueNode> {
    create(&node, "next")?;
    assert_eq!(state(&node, "next")?, text("queued"));
    assert_eq!(&get(&node, id)?, expected);
    drop(node);
    let node = open_with(path, config())?;
    assert_eq!(state(&node, "next")?, text("queued"));
    assert_eq!(&get(&node, id)?, expected);
    Ok(node)
}

#[test]
fn a_named_value_that_would_make_its_flow_too_large_is_refused_and_the_shard_goes_on() -> TestResult
{
    let path = directory("large-values")?;
    let node = open_with(&path, config())?;
    create(&node, "f")?;
    let taken = until_too_large(|n| put(&node, "f", &format!("v{n}"), bytes("v", VALUE)))?;
    assert!((8..=10).contains(&taken), "{taken} values were taken");
    let whole = get(&node, "f")?;
    // Refused again, and a smaller one still fits.
    too_large(
        put(&node, "f", "more", bytes("m", VALUE))?,
        "ERR flow is too large",
    )?;
    assert_eq!(get(&node, "f")?, whole);
    let node = goes_on(&path, node, "f", &whole)?;
    // A Flow at its limit is still worked: claimed, extended and completed.
    let lease = claimed(&node, "f")?;
    let more = with(&lease, &[("lease_ms", Term::Int(700_000))]);
    run(&node, "FLOW.EXTEND_LEASE", &more)??;
    run(
        &node,
        "FLOW.COMPLETE",
        &with(&lease, &[("result", text("done"))]),
    )??;
    assert_eq!(state(&node, "f")?, text("completed"));
    Ok(())
}

#[test]
fn a_signal_an_effect_and_a_result_that_would_make_their_flow_too_large_are_refused() -> TestResult
{
    let path = directory("large-changes")?;
    let node = open_with(&path, config())?;
    create(&node, "f")?;
    let signal = |n: usize, value: Term| {
        let entries = [
            ("id", text("f")),
            ("partition_key", text("p")),
            ("signal", text("note")),
            ("values", map(&[(format!("s{n}").as_str(), value)])),
        ];
        run(&node, "FLOW.SIGNAL", &entries)
    };
    let taken = until_too_large(|n| signal(n, bytes("s", VALUE)))?;
    assert!((8..=10).contains(&taken), "{taken} signals were taken");
    let lease = claimed(&node, "f")?;
    let digest = with(
        &lease,
        &[
            ("effect_key", text("pay")),
            ("effect_type", text("payment")),
            ("operation_digest", bytes("d", 2 * VALUE)),
            ("idempotency_key", text("k")),
        ],
    );
    too_large(
        run(&node, "FLOW.EFFECT.RESERVE", &digest)?,
        "ERR flow is too large",
    )?;
    let result = with(&lease, &[("result", bytes("r", 2 * VALUE))]);
    too_large(
        run(&node, "FLOW.COMPLETE", &result)?,
        "ERR flow is too large",
    )?;
    let step = with(
        &lease,
        &[
            ("from_state", text("running")),
            ("to_state", text("next")),
            ("payload", bytes("p", 2 * VALUE)),
        ],
    );
    too_large(
        run(&node, "FLOW.TRANSITION", &step)?,
        "ERR flow is too large",
    )?;
    let whole = get(&node, "f")?;
    assert_eq!(field(&whole, "state"), text("running"));
    let node = goes_on(&path, node, "f", &whole)?;
    run(
        &node,
        "FLOW.COMPLETE",
        &with(&lease, &[("result", text("small"))]),
    )??;
    assert_eq!(state(&node, "f")?, text("completed"));
    Ok(())
}

#[test]
fn children_and_forks_too_large_together_are_refused_and_none_is_made() -> TestResult {
    let path = directory("large-groups")?;
    let node = open_with(&path, config())?;
    create(&node, "parent")?;
    let lease = claimed(&node, "parent")?;
    let children = |count: usize| {
        Term::List(
            (0..count)
                .map(|n| map(&[("id", text(&format!("kid-{n}"))), ("type", text("kid"))]))
                .collect(),
        )
    };
    let spawn = |count: usize| {
        let more = [
            ("from_state", text("running")),
            ("group_id", text("g")),
            ("wait_state", text("waiting")),
            ("success", text("ok")),
            ("failure", text("bad")),
            ("values", map(&[("doc", bytes("doc", VALUE / 2))])),
            ("children", children(count)),
        ];
        run(&node, "FLOW.SPAWN_CHILDREN", &with(&lease, &more))
    };
    let whole = get(&node, "parent")?;
    too_large(spawn(40)?, "ERR flow command is too large")?;
    assert_eq!(get(&node, "parent")?, whole);
    assert_eq!(get(&node, "kid-0")?, Term::Nil);
    spawn(10)??;
    assert_eq!(state(&node, "kid-9")?, text("queued"));
    // A fork copies its source once for each run.
    create(&node, "source")?;
    put(&node, "source", "doc", bytes("doc", VALUE / 2))??;
    let versions = run(
        &node,
        "FLOW.HISTORY",
        &[("id", text("source")), ("partition_key", text("p"))],
    )??;
    let Term::List(events) = versions else {
        return Err("no history".into());
    };
    let Some(Term::List(last)) = events.last() else {
        return Err("no event".into());
    };
    let event = last.first().cloned().ok_or("no event id")?;
    let fork = |arm: &str, count: i64| {
        let entries = [
            ("id", text("source")),
            ("partition_key", text("p")),
            ("to_event", event.clone()),
            ("group", text("g")),
            ("arm", text(arm)),
            ("count", Term::Int(count)),
        ];
        run(&node, "FLOW.FORK", &entries)
    };
    too_large(fork("many", 40)?, "ERR flow command is too large")?;
    fork("few", 10)??;
    let whole = get(&node, "parent")?;
    goes_on(&path, node, "parent", &whole)?;
    Ok(())
}

#[test]
fn a_closed_parent_cancels_children_too_large_together() -> TestResult {
    let path = directory("large-close")?;
    let node = open_with(&path, config())?;
    create(&node, "parent")?;
    let mut lease = claimed(&node, "parent")?;
    lease.push(("from_state", text("running")));
    for group in 0..3 {
        let children = (0..7)
            .map(|n| {
                map(&[
                    ("id", text(&format!("kid-{group}-{n}"))),
                    ("type", text("kid")),
                    ("values", map(&[("doc", bytes("doc", VALUE))])),
                ])
            })
            .collect();
        let more = [
            ("group_id", text(&format!("g{group}"))),
            ("wait", text("none")),
            ("success", text("ok")),
            ("failure", text("bad")),
            ("children", Term::List(children)),
        ];
        let spawned = run(&node, "FLOW.SPAWN_CHILDREN", &with(&lease, &more))?;
        // A group nobody waits for leaves its parent as it was.
        spawned.map_err(|error| format!("group {group}: {error}"))?;
        let parent = get(&node, "parent")?;
        if field(&parent, "state") != text("running") {
            lease = vec![
                ("id", text("parent")),
                ("partition_key", text("p")),
                ("fencing_token", field(&parent, "fencing_token")),
            ];
        }
    }
    let parent = get(&node, "parent")?;
    let cancel = [
        ("id", text("parent")),
        ("partition_key", text("p")),
        ("fencing_token", field(&parent, "fencing_token")),
        ("lease_token", field(&parent, "lease_token")),
    ];
    run(&node, "FLOW.CANCEL", &cancel)??;
    let whole = get(&node, "parent")?;
    assert_eq!(field(&whole, "state"), text("cancelled"));
    let node = goes_on(&path, node, "parent", &whole)?;
    for group in 0..3 {
        for n in 0..7 {
            let kid = format!("kid-{group}-{n}");
            assert_eq!(state(&node, &kid)?, text("cancelled"), "{kid}");
        }
    }
    Ok(())
}

#[test]
fn a_spawn_near_the_limit_is_taken_and_all_its_children_end() -> TestResult {
    // Their ends add to the parent, not to the record that makes them: 32
    // times as many go in a record of the default size, as in v0.2.15.
    const KIDS: usize = 1_875;
    let path = directory("large-spawn")?;
    let node = open_with(&path, config())?;
    create(&node, "parent")?;
    let lease = claimed(&node, "parent")?;
    let children = (0..KIDS)
        .map(|n| map(&[("id", text(&format!("kid-{n:060}"))), ("type", text("kid"))]))
        .collect();
    let more = [
        ("from_state", text("running")),
        ("group_id", text("g")),
        ("wait_state", text("waiting")),
        ("success", text("ok")),
        ("failure", text("bad")),
        ("children", Term::List(children)),
    ];
    run(&node, "FLOW.SPAWN_CHILDREN", &with(&lease, &more))??;
    let request = ClaimFlows {
        flow_type: b"kid".to_vec(),
        partitions: Some(vec![b"p".to_vec()]),
        ..claim_request(KIDS)
    };
    let jobs = call(|reply| node.claim(request, reply))??;
    assert_eq!(jobs.len(), KIDS);
    let ended = complete(&node, jobs.iter().map(completion).collect())?;
    assert!(ended.iter().all(Result::is_ok), "{ended:?}");
    let whole = get(&node, "parent")?;
    assert_eq!(field(&whole, "state"), text("ok"));
    goes_on(&path, node, "parent", &whole)?;
    Ok(())
}

#[test]
fn a_finished_flow_keeps_replaced_values_where_they_are_when_they_take_too_much() -> TestResult {
    let path = directory("large-kept")?;
    let node = open_with(&path, config())?;
    create(&node, "f")?;
    for n in 0..30 {
        put(&node, "f", "doc", bytes(&format!("version-{n}"), VALUE))??;
    }
    wait_for_cold(&path, u64::try_from(29 * VALUE)?)?;
    let before = cold_bytes(&path)?;
    let lease = claimed(&node, "f")?;
    run(&node, "FLOW.COMPLETE", &lease)??;
    std::thread::sleep(Duration::from_millis(600));
    // Its image would read every version back and write them again.
    let grew = cold_bytes(&path)?.saturating_sub(before);
    assert!(
        grew < u64::try_from(3 * VALUE)?,
        "finishing wrote {grew} bytes"
    );
    let whole = get(&node, "f")?;
    assert_eq!(field(&whole, "state"), text("completed"));
    let read = |node: &QueueNode| -> TestResult<Vec<Term>> {
        let entries = [
            ("id", text("f")),
            ("partition_key", text("p")),
            ("values", Term::Bool(true)),
            ("payload_max_bytes", Term::Int(64_000)),
        ];
        match run(node, "FLOW.HISTORY", &entries)?? {
            Term::List(events) => Ok(events),
            other => Err(format!("history reads as {other:?}").into()),
        }
    };
    let events = read(&node)?;
    assert_eq!(events.len(), 33);
    let node = goes_on(&path, node, "f", &whole)?;
    assert_eq!(read(&node)?, events);
    Ok(())
}
