//! A finished Flow whose type has a class stays past its retention until it is
//! in a pack: over a snapshot, a start and a change of leader.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use wf_application::commands::flow::Term;
use wf_application::commands::queue::QueueService;
use wf_consensus::group::NEWEST;
use wf_node::composition::QueueNode;

use super::super::call;
use super::super::replica::{MEMBERS, open_with, peers, serving};
use super::{Store, TestResult, archive, archiving, directory, field, finish, policy, run, text};

/// Whether `node` still has Flow `id` of partition `p`.
pub(super) fn has(node: &QueueNode, id: &str) -> TestResult<bool> {
    let named = [("id", text(id)), ("partition_key", text("p"))];
    Ok(run(node, "FLOW.GET", &named)?? != Term::Nil)
}

/// How many Flows of `flow_type` in partition `p` completed.
fn completed(node: &QueueNode, flow_type: &str) -> TestResult<Term> {
    let of = [("type", text(flow_type)), ("partition_key", text("p"))];
    Ok(field(&run(node, "FLOW.INFO", &of)??, "completed"))
}

/// Removes what is due until Flow `id` is gone.
fn until_gone(node: &QueueNode, id: &str) -> TestResult {
    let started = Instant::now();
    while has(node, id)? {
        assert!(started.elapsed() < Duration::from_secs(20), "{id} stays");
        run(node, "FLOW.RETENTION_CLEANUP", &[])??;
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

#[test]
fn a_flow_that_waits_outlasts_its_retention_a_snapshot_and_a_start() -> TestResult {
    let path = directory("archive-aside")?;
    let store = Arc::new(Store::default());
    let node = archiving(&path, &store)?;
    policy(&node, "t", text("audit"))?;
    finish(&node, "t", "kept", 1)?;
    finish(&node, "u", "plain", 1)?;
    until_gone(&node, "plain")?;
    assert!(has(&node, "kept")?);
    assert_eq!(completed(&node, "t")?, Term::Int(1));
    node.snapshot()?;
    drop(node);

    let node = archiving(&path, &store)?;
    finish(&node, "u", "plain", 1)?;
    until_gone(&node, "plain")?;
    assert!(has(&node, "kept")?);
    assert_eq!(completed(&node, "t")?, Term::Int(1));
    drop(node);

    // The same from the log alone.
    let node = archiving(&path, &store)?;
    assert!(has(&node, "kept")?);
    policy(&node, "t", Term::Nil)?;
    until_gone(&node, "kept")
}

#[test]
fn every_member_has_what_waits_and_the_next_leader_goes_on() -> TestResult {
    let path = directory("archive-aside-group")?;
    let peers = peers()?;
    let store = Arc::new(Store::default());
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        let mut node = open_with(&path, id, &peers, (0, true))?;
        node.archive_to(archive(&store))?;
        nodes.insert(id, node);
    }
    let led = serving(&nodes, "probe-1")?;
    let leader = nodes.get(&led).ok_or("no leader")?;
    assert_eq!(
        call(|reply| leader.finalize_upgrade(reply))?,
        Ok(Ok(NEWEST))
    );
    policy(leader, "t", text("audit"))?;
    finish(leader, "t", "kept", 1)?;
    finish(leader, "u", "plain", 1)?;
    until_gone(leader, "plain")?;
    for (id, node) in &nodes {
        assert!(!has(node, "plain")?, "member {id}");
        assert!(has(node, "kept")?, "member {id}");
        assert_eq!(completed(node, "t")?, Term::Int(1), "member {id}");
    }

    drop(nodes.remove(&led));
    let next = serving(&nodes, "probe-2")?;
    let leader = nodes.get(&next).ok_or("no next leader")?;
    finish(leader, "u", "plain", 1)?;
    until_gone(leader, "plain")?;
    assert!(has(leader, "kept")?);
    policy(leader, "t", Term::Nil)?;
    until_gone(leader, "kept")
}
