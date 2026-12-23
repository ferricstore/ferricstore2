//! A data directory belongs to a lone node or to a group's member (ADR-052):
//! neither starts empty on what the other left there, and a member that finds a
//! lone node's data founds its group with it.

use std::collections::BTreeMap;

use wf_application::commands::flow::Term;
use wf_node::composition::QueueNode;
use wf_test_support::ports::loopback;

use super::super::backup::get;
use super::super::{
    TestResult, claim, complete, completion, create as create_all, directory, open_with,
};
use super::{config, open, serving};

/// Ten Flows finished with a result on `node`, which their record keeps on
/// disk, and ten waiting.
pub(super) fn work(node: &QueueNode) -> TestResult<Vec<String>> {
    let ids: Vec<String> = (0..20).map(|at| format!("w{at}")).collect();
    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    assert!(create_all(node, &refs)?.iter().all(Result::is_ok));
    let done = claim(node, 10)?
        .iter()
        .map(|job| {
            let mut done = completion(job);
            done.result = Some(b"result".to_vec());
            done
        })
        .collect();
    assert!(complete(node, done)?.iter().all(Result::is_ok));
    Ok(ids)
}

pub(super) fn finished(node: &QueueNode, ids: &[String]) -> TestResult<usize> {
    let mut finished = 0;
    for id in ids {
        let flow = get(node, id)?;
        assert_ne!(flow, Term::Nil, "{id} is gone");
        if flow.get(b"state") == Some(&Term::text("completed")) {
            assert_eq!(flow.get(b"result"), Some(&Term::text("result")), "{id}");
            finished += 1;
        }
    }
    Ok(finished)
}

#[test]
fn a_lone_node_does_not_start_empty_on_a_members_data() -> TestResult {
    let root = directory("lone-on-member")?;
    let peers = BTreeMap::from([(1, loopback()?)]);
    let (ids, done) = {
        let nodes = BTreeMap::from([(1, open(&root, 1, &peers)?)]);
        serving(&nodes, "probe")?;
        let node = nodes.get(&1).ok_or("the member")?;
        let ids = work(node)?;
        let done = finished(node, &ids)?;
        (ids, done)
    };
    match open_with(&root.join("n1"), config()) {
        Err(error) => {
            let error = error.to_string();
            assert!(error.contains("group"), "{error}");
        }
        Ok(node) => {
            let kept = ids
                .iter()
                .filter(|id| get(&node, id).is_ok_and(|flow| flow != Term::Nil))
                .count();
            return Err(format!("the lone node started with {kept} of {} Flows", ids.len()).into());
        }
    }
    let nodes = BTreeMap::from([(1, open(&root, 1, &peers)?)]);
    serving(&nodes, "again")?;
    let node = nodes.get(&1).ok_or("the member")?;
    assert_eq!(finished(node, &ids)?, done);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// A release from before ADR-052 let either kind of node start beside the
/// other's data and work there; both still find their own.
#[test]
fn either_kind_of_node_opens_its_own_data_beside_the_others() -> TestResult {
    let root = directory("lone-beside-member")?;
    let (data, aside) = (root.join("n1"), root.join("aside"));
    let ids = work(&open_with(&data, config())?)?;
    std::fs::rename(&data, &aside)?;
    let peers = BTreeMap::from([(1, loopback()?)]);
    let nodes = BTreeMap::from([(1, open(&root, 1, &peers)?)]);
    serving(&nodes, "member")?;
    drop(nodes);
    for store in ["log", "snapshots", "stubs"] {
        std::fs::rename(aside.join(store), data.join(store))?;
    }
    let nodes = BTreeMap::from([(1, open(&root, 1, &peers)?)]);
    serving(&nodes, "again")?;
    let node = nodes.get(&1).ok_or("the member")?;
    assert_ne!(get(node, "member")?, Term::Nil);
    assert_eq!(get(node, &ids[0])?, Term::Nil);
    drop(nodes);
    let node = open_with(&data, config())?;
    assert_ne!(get(&node, &ids[0])?, Term::Nil);
    assert_eq!(get(&node, "member")?, Term::Nil);
    drop(node);
    std::fs::remove_dir_all(root)?;
    Ok(())
}
