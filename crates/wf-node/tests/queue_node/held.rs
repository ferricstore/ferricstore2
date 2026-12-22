//! A node opened on hold (ADR-049) does nothing by itself: an operator looks
//! at what was restored, cancels what the world has seen already, and opens it
//! again without the hold.

use std::path::Path;
use std::sync::mpsc;
use std::time::Duration;

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{ClaimFlows, QueueService};
use wf_node::composition::{QueueNode, QueueNodeConfig};

use super::{
    TestResult, call, claim, claim_request, complete, completion, create, directory, open_with,
};

const SOON: Duration = Duration::from_millis(100);
/// Long enough for a node that is not held to have done all of it.
const A_WHILE: Duration = Duration::from_millis(1_500);

fn config(held: bool) -> QueueNodeConfig {
    QueueNodeConfig {
        shards: 2,
        retention_ms: 1,
        schedule_poll: Some(SOON),
        held,
        ..QueueNodeConfig::default()
    }
}

fn text(value: &str) -> Term {
    Term::text(value)
}

fn map(entries: &[(&str, Term)]) -> Term {
    Term::Map(
        entries
            .iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
            .collect(),
    )
}

fn run(node: &QueueNode, name: &str, entries: &[(&str, Term)]) -> TestResult<Result<Term, String>> {
    let command = flow::parse(name, &map(entries))?;
    let answer = call(|reply| node.execute(command, reply))?;
    Ok(answer.map_err(|error| error.to_string()))
}

/// The state of Flow `id`; `None` when there is no such Flow.
fn state(node: &QueueNode, id: &str) -> TestResult<Option<Term>> {
    let record = run(node, "FLOW.GET", &[("id", text(id))])??;
    Ok(record.get(b"state").cloned())
}

/// Claims from the type whose Flow is past its active time, which fails it.
fn claim_slow(node: &QueueNode) -> TestResult<usize> {
    let request = ClaimFlows {
        flow_type: b"slow".to_vec(),
        ..claim_request(1)
    };
    Ok(call(|reply| node.claim(request, reply))??.len())
}

/// A node on hold over one that had a Flow waiting, one leased and past its
/// lease, one past its active time, one finished, and a schedule that is due.
fn held(path: &Path) -> TestResult<QueueNode> {
    {
        let node = open_with(
            path,
            QueueNodeConfig {
                schedule_poll: None,
                retention_ms: 60_000,
                ..config(false)
            },
        )?;
        assert!(
            create(&node, &["done", "leased"])?
                .iter()
                .all(Result::is_ok)
        );
        let request = ClaimFlows {
            lease_ms: 1,
            ..claim_request(2)
        };
        let jobs = call(|reply| node.claim(request, reply))??;
        let done = jobs.iter().filter(|job| job.id == b"done");
        assert!(
            complete(&node, done.map(completion).collect())?
                .iter()
                .all(Result::is_ok)
        );
        assert!(create(&node, &["waiting"])?.iter().all(Result::is_ok));
        run(
            &node,
            "FLOW.CREATE",
            &[
                ("id", text("overdue")),
                ("type", text("slow")),
                ("max_active_ms", Term::Int(1)),
            ],
        )??;
        let target = map(&[("id", text("scheduled")), ("type", text("jobs"))]);
        run(
            &node,
            "FLOW.SCHEDULE.CREATE",
            &[
                ("id", text("due")),
                ("target", target),
                ("at_ms", Term::Int(5_000)),
                ("now_ms", Term::Int(1_000)),
            ],
        )??;
    }
    open_with(path, config(true))
}

#[test]
fn a_node_on_hold_does_nothing_by_itself_and_goes_on_without_the_hold() -> TestResult {
    let path = directory("held-quiet")?;
    let node = held(&path)?;
    std::thread::sleep(A_WHILE);
    // A round, for a shard that only looks when it has one.
    assert!(create(&node, &["new"])?.iter().all(Result::is_ok));
    assert_eq!(state(&node, "done")?, Some(text("completed")));
    assert_eq!(state(&node, "leased")?, Some(text("running")));
    assert_eq!(claim_slow(&node)?, 0);
    assert_eq!(state(&node, "overdue")?, Some(text("queued")));
    assert_eq!(state(&node, "waiting")?, Some(text("queued")));
    assert_eq!(state(&node, "scheduled")?, None);
    // What the operator does not want done is cancelled.
    run(
        &node,
        "FLOW.CANCEL",
        &[("id", text("waiting")), ("fencing_token", Term::Int(0))],
    )??;
    drop(node);

    let node = open_with(&path, config(false))?;
    std::thread::sleep(A_WHILE);
    assert_eq!(state(&node, "scheduled")?, Some(text("queued")));
    let mut ids: Vec<Vec<u8>> = claim(&node, 10)?.into_iter().map(|job| job.id).collect();
    ids.sort_unstable();
    assert_eq!(ids, [b"new".to_vec(), b"scheduled".to_vec()]);
    assert_eq!(claim_slow(&node)?, 0);
    assert_ne!(state(&node, "overdue")?, Some(text("queued")));
    assert_eq!(state(&node, "done")?, None);
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[test]
fn a_node_on_hold_hands_out_no_work() -> TestResult {
    let path = directory("held-claims")?;
    let node = held(&path)?;
    assert_eq!(claim(&node, 10)?, []);
    for (reclaim, states) in [
        (Some(0), vec![b"queued".to_vec()]),
        (None, vec![b"running".to_vec()]),
    ] {
        let request = ClaimFlows {
            reclaim,
            states,
            ..claim_request(10)
        };
        assert_eq!(call(|reply| node.claim(request, reply))??, []);
    }
    let start = [
        ("id", text("started")),
        ("type", text("jobs")),
        ("initial_state", text("queued")),
        ("worker", text("w")),
        ("lease_ms", Term::Int(1_000)),
    ];
    let refused = run(&node, "FLOW.START_AND_CLAIM", &start)?;
    assert_eq!(refused, Err("ERR the node is on hold (--hold)".to_owned()));
    assert_eq!(state(&node, "started")?, None);
    let steps = [
        ("type", text("jobs")),
        ("steps", Term::Int(1)),
        ("items", Term::List(vec![map(&[("id", text("stepped"))])])),
        ("worker", text("w")),
        ("lease_ms", Term::Int(1_000)),
    ];
    let replies = format!("{:?}", run(&node, "FLOW.RUN_STEPS_MANY", &steps)?);
    assert_eq!(state(&node, "stepped")?, None, "{replies}");
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[test]
fn a_blocking_claim_on_hold_waits_out_its_time_without_spinning() -> TestResult {
    let path = directory("held-blocking")?;
    let node = held(&path)?;
    let (sender, answers) = mpsc::channel();
    let request = ClaimFlows {
        block_ms: Some(400),
        ..claim_request(1)
    };
    let started = std::time::Instant::now();
    node.claim(
        request,
        Box::new(move |result| {
            // The test may have finished and dropped the receiver.
            let _delivered = sender.send(result);
        }),
    );
    assert!(create(&node, &["arrives"])?.iter().all(Result::is_ok));
    assert_eq!(answers.recv_timeout(Duration::from_secs(5))??, []);
    assert!(started.elapsed() >= Duration::from_millis(400));
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}
