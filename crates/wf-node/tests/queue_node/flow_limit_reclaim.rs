//! A Flow taken back from a worker that is gone holds one place of its limit,
//! not one for each worker it had (ADR-014 step 15d): its new claim spends a
//! credit and gives back the one of the claim before.

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{ClaimFlows, QueueService};
use wf_node::composition::QueueNode;

use super::{TestResult, call, directory, open};

const SCOPE: &str = "reclaimed";

fn map(entries: &[(&str, Term)]) -> Term {
    Term::Map(
        entries
            .iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
            .collect(),
    )
}

fn run(node: &QueueNode, name: &str, entries: &[(&str, Term)]) -> TestResult<Term> {
    let command = flow::parse(name, &map(entries))?;
    Ok(call(|reply| node.execute(command, reply))??)
}

/// A claim of two Flows at `now` for a second, under the limit.
fn claim(now: i64) -> TestResult<ClaimFlows> {
    let options = map(&[
        ("type", Term::text("t")),
        ("partition_key", Term::text("p")),
        ("worker", Term::text(&format!("w{now}"))),
        ("lease_ms", Term::Int(1_000)),
        ("limit", Term::Int(2)),
        ("now_ms", Term::Int(now)),
        ("governance_limit_scope", Term::text(SCOPE)),
        ("governance_shard_id", Term::Int(0)),
    ]);
    Ok(flow::claim::parse("FLOW.CLAIM_DUE", &options)?.request)
}

/// The limit's credits left and in use, once releases have landed.
fn credits(node: &QueueNode) -> TestResult<(Term, Term)> {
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

/// Two Flows of a type under a limit of five are claimed, and taken back twice.
fn taken_back(packed: bool, indexed: bool) -> TestResult {
    let path = directory(&format!("limit-reclaim-{packed}-{indexed}"))?;
    let node = open(&path, 4)?;
    if indexed {
        let names = Term::List(vec![Term::text("tenant")]);
        let set = [("type", Term::text("t")), ("indexed_attributes", names)];
        run(&node, "FLOW.POLICY.SET", &set)?;
    }
    let lease = [
        ("scope", Term::text(SCOPE)),
        ("shard_id", Term::Int(0)),
        ("amount", Term::Int(5)),
        ("limit", Term::Int(5)),
        ("ttl_ms", Term::Int(900_000)),
        ("now_ms", Term::Int(1_000)),
    ];
    run(&node, "FLOW.LIMIT.LEASE", &lease)?;
    for id in ["f1", "f2"] {
        let create = [
            ("id", Term::text(id)),
            ("type", Term::text("t")),
            ("partition_key", Term::text("p")),
            ("now_ms", Term::Int(1_000)),
        ];
        run(&node, "FLOW.CREATE", &create)?;
    }
    for now in [1_001, 3_000, 5_000] {
        let claim = claim(now)?;
        let claimed = if packed {
            call(|reply| node.claim_due_packed(claim, reply))??.len()
        } else {
            call(|reply| node.claim(claim, reply))??.len()
        };
        assert_eq!(claimed, 2, "at {now}");
        assert_eq!(
            credits(&node)?,
            (Term::Int(3), Term::Int(2)),
            "two run at {now}, packed {packed}, indexed {indexed}"
        );
    }
    drop(node);
    let node = open(&path, 4)?;
    assert_eq!(credits(&node)?, (Term::Int(3), Term::Int(2)), "reopened");
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[test]
fn a_flow_taken_back_gives_back_the_place_of_its_last_worker() -> TestResult {
    taken_back(false, false)
}

#[test]
fn a_flow_taken_back_in_a_packed_claim_gives_back_the_place_of_its_last_worker() -> TestResult {
    taken_back(true, false)
}

#[test]
fn a_flow_with_indexed_attributes_taken_back_gives_back_the_place_of_its_last_worker() -> TestResult
{
    taken_back(false, true)?;
    taken_back(true, true)
}
