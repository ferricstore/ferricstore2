//! A policy's running limit in a group (ADR-014 step 15d): every member that
//! takes over holds claims to it, whether it applied the policy as a follower
//! or read it back from its log.

use std::collections::BTreeMap;

use wf_application::commands::flow::{self, Term};
use wf_application::commands::queue::{QueueService, ServiceError};
use wf_node::composition::QueueNode;

use super::super::{TestResult, call, directory};
use super::{MEMBERS, open, peers, run, serving};

fn map(key: &str, value: Term) -> Term {
    Term::Map(vec![(key.as_bytes().to_vec(), value)])
}

/// Lets `most` Flows of type `limited` run at once.
fn limit(node: &QueueNode, most: i64, enforcement: &str) -> TestResult {
    let rule = Term::Map(vec![
        (b"limit".to_vec(), Term::Int(most)),
        (b"enforcement".to_vec(), Term::text(enforcement)),
    ]);
    let limits = map("limits", map("running", rule));
    let states = map("queued", map("governance", limits));
    let set = [("type", Term::text("limited")), ("states", states)];
    run(node, "FLOW.POLICY.SET", &set)?;
    Ok(())
}

fn create(node: &QueueNode, id: &str) -> TestResult {
    let flow = [
        ("id", Term::text(id)),
        ("type", Term::text("limited")),
        ("partition_key", Term::text("p")),
    ];
    run(node, "FLOW.CREATE", &flow)?;
    Ok(())
}

/// Claims one Flow: whether it got it, or the limit refused it.
fn claims(node: &QueueNode) -> TestResult<bool> {
    let claim = flow::claim::parse(
        "FLOW.CLAIM_DUE",
        &Term::Map(vec![
            (b"type".to_vec(), Term::text("limited")),
            (b"state".to_vec(), Term::text("queued")),
            (b"partition_key".to_vec(), Term::text("p")),
            (b"worker".to_vec(), Term::text("w")),
            (b"lease_ms".to_vec(), Term::Int(600_000)),
            (b"limit".to_vec(), Term::Int(1)),
        ]),
    )?;
    match call(|reply| node.claim(claim.request, reply))? {
        Ok(claimed) => {
            assert_eq!(claimed.len(), 1);
            Ok(true)
        }
        Err(ServiceError::Governance(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

#[test]
fn a_running_limit_holds_after_a_takeover_and_a_restart_of_the_whole_group() -> TestResult {
    let path = directory("replica-limit")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let first = serving(&nodes, "probe-1")?;
    let leader = nodes.get(&first).ok_or("no leader")?;
    limit(leader, 1, "strict_global")?;
    for id in ["l1", "l2", "l3", "l4"] {
        create(leader, id)?;
    }
    assert!(claims(leader)?);
    assert!(!claims(leader)?, "one runs already");
    // A follower that applied the policy takes over.
    drop(nodes.remove(&first));
    let second = serving(&nodes, "probe-2")?;
    let leader = nodes.get(&second).ok_or("no leader")?;
    assert!(!claims(leader)?, "one ran before the takeover");
    // Every member starts again from its log.
    nodes.clear();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let third = serving(&nodes, "probe-3")?;
    let leader = nodes.get(&third).ok_or("no leader")?;
    assert!(!claims(leader)?, "one ran before the restart");
    Ok(())
}

/// A leader sets places aside for the claims that come next, and spends one
/// before it hands a Flow out. What it did not hand out goes with it.
#[test]
fn places_no_flow_holds_are_free_after_a_takeover_and_a_restart_of_the_whole_group() -> TestResult {
    let path = directory("replica-limit-places")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let first = serving(&nodes, "probe-1")?;
    let leader = nodes.get(&first).ok_or("no leader")?;
    limit(leader, 4, "approximate_global")?;
    for id in ["l1", "l2", "l3", "l4", "l5", "l6"] {
        create(leader, id)?;
    }
    // One runs, and this leader keeps the other three places.
    assert!(claims(leader)?);
    drop(nodes.remove(&first));
    let second = serving(&nodes, "probe-2")?;
    let leader = nodes.get(&second).ok_or("no leader")?;
    assert!(claims(leader)?, "one ran before the takeover, of four");
    // Every member starts again from its log.
    nodes.clear();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let third = serving(&nodes, "probe-3")?;
    let leader = nodes.get(&third).ok_or("no leader")?;
    assert!(claims(leader)?, "two ran before the restart");
    assert!(claims(leader)?, "three run");
    assert!(!claims(leader)?, "four run");
    Ok(())
}
