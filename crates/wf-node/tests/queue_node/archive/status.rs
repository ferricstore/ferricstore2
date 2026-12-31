//! `FLOW.ARCHIVE.STATUS`: what is in packs, what waits and what went wrong.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use wf_application::commands::flow::Term;
use wf_application::commands::queue::{QueueService, ServiceError};
use wf_consensus::group::NEWEST;
use wf_node::composition::{ArchiveStanding, QueueNode};

use super::super::call;
use super::super::replica::{MEMBERS, open_with, peers, serving};
use super::read::list::three;
use super::{
    Store, TestResult, archive, archiving, directory, field, finish, map, open, policy, run, says,
    text,
};

/// What `node` says of its archive.
pub(super) fn status(node: &QueueNode) -> TestResult<Term> {
    Ok(run(node, "FLOW.ARCHIVE.STATUS", &[])??)
}

/// What it says of `class`: `None` when it does not name it.
pub(super) fn class(status: &Term, class: &str) -> Option<Term> {
    let Term::List(classes) = field(status, "classes") else {
        return None;
    };
    classes
        .into_iter()
        .find(|told| field(told, "class") == text(class))
}

/// A number it says of `name`.
pub(super) fn count(status: &Term, name: &str, what: &str) -> TestResult<i64> {
    let class = class(status, name).ok_or_else(|| format!("no class {name}: {status:?}"))?;
    match field(&class, what) {
        Term::Int(count) => Ok(count),
        other => Err(format!("{what} is {other:?}").into()),
    }
}

/// Asks until `done` says so of the answer, at most 20 seconds.
pub(super) fn until(
    node: &QueueNode,
    done: impl Fn(&Term) -> TestResult<bool>,
) -> TestResult<Term> {
    let started = Instant::now();
    loop {
        let status = status(node)?;
        if done(&status)? {
            return Ok(status);
        }
        if started.elapsed() > Duration::from_secs(20) {
            return Err(format!("still {status:?}").into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Whoever restored a node from a backup compares them with the bucket, so they
/// are those of the packs that it reads and of no other.
#[test]
fn a_node_tells_which_objects_it_reads() -> TestResult {
    let objects = |node: &QueueNode| -> TestResult<Vec<String>> {
        let told = run(
            node,
            "FLOW.ARCHIVE.STATUS",
            &[("objects", Term::Bool(true))],
        )??;
        let Term::List(objects) = field(&told, "objects") else {
            return Err(format!("no objects: {told:?}").into());
        };
        let name = |object| match object {
            Term::Bin(name) => Ok(String::from_utf8(name)?),
            other => Err(format!("{other:?}").into()),
        };
        objects.into_iter().map(name).collect()
    };
    let store = Arc::new(Store::default());
    let (_, node) = three("archive-status-objects", &store)?;
    assert_eq!(objects(&node)?, store.names());
    assert_eq!(field(&status(&node)?, "objects"), Term::Nil);
    // One that was given up is not read any more, also while it is there.
    let before = store.names();
    store.keep(true);
    let options = [("id", text("c")), ("partition_key", text("p"))];
    assert!(run(&node, "FLOW.ARCHIVE.ERASE", &options)?.is_err());
    let now = objects(&node)?;
    assert_eq!((store.names().len(), now.len()), (8, 6));
    assert_eq!(now.iter().filter(|name| !before.contains(name)).count(), 2);

    let node = open(&directory("archive-status-none")?, 2)?;
    let asked = [("objects", Term::Bool(true))];
    let said = says(run(&node, "FLOW.ARCHIVE.STATUS", &asked)?);
    assert!(said.contains("this node has no archive"), "{said}");
    Ok(())
}

#[test]
fn a_node_tells_what_waits_in_each_class() -> TestResult {
    let path = directory("archive-status")?;
    let node = archiving(&path, &Arc::new(Store::default()))?;
    let empty = |name: &str| {
        map(&[
            ("begun", Term::Int(0)),
            ("bytes", Term::Int(0)),
            ("class", text(name)),
            ("finished_from_ms", Term::Nil),
            ("finished_to_ms", Term::Nil),
            ("flows", Term::Int(0)),
            ("packs", Term::Int(0)),
            ("raw_bytes", Term::Int(0)),
            ("unreadable", Term::Int(0)),
            ("waiting", Term::Int(0)),
            ("waiting_bytes", Term::Int(0)),
            ("waiting_since_ms", Term::Nil),
        ])
    };
    let expected = map(&[
        ("classes", Term::List(vec![empty("audit"), empty("cold")])),
        ("configured", Term::Bool(true)),
        ("last_error", Term::Nil),
        ("last_error_at_ms", Term::Nil),
    ]);
    assert_eq!(status(&node)?, expected);

    policy(&node, "t", text("audit"))?;
    for id in ["a", "b", "c"] {
        finish(&node, "t", id, 1)?;
    }
    let told = until(&node, |told| {
        Ok(count(told, "audit", "waiting")? == 3 && count(told, "audit", "waiting_bytes")? > 0)
    })?;
    assert!(count(&told, "audit", "waiting_since_ms")? > 1_700_000_000_000);
    assert_eq!(class(&told, "cold"), Some(empty("cold")));
    Ok(())
}

#[test]
fn a_node_without_an_archive_says_so_and_what_waits_for_one() -> TestResult {
    let path = directory("archive-status-none")?;
    let store = Arc::new(Store::default());
    let node = archiving(&path, &store)?;
    policy(&node, "t", text("audit"))?;
    finish(&node, "t", "a", 1)?;
    drop(node);
    let node = open(&path, 2)?;
    let waits = |told: &Term| Ok(class(told, "audit").is_some());
    let told = until(&node, waits)?;
    assert_eq!(field(&told, "configured"), Term::Bool(false));
    // No pack is tried, and none will be until somebody sees to it.
    let failing = ArchiveStanding {
        failing: true,
        ..ArchiveStanding::default()
    };
    assert_eq!(node.measure().archive, Some(failing));
    assert_eq!(count(&told, "audit", "waiting")?, 1);
    assert_eq!(class(&told, "cold"), None);
    policy(&node, "t", Term::Nil)?;
    assert_eq!(node.measure().archive, None);
    Ok(())
}

#[test]
fn only_the_leader_tells() -> TestResult {
    let path = directory("archive-status-group")?;
    let peers = peers()?;
    let store = Arc::new(Store::default());
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        let mut node = open_with(&path, id, &peers, (0, true))?;
        node.archive_to(archive(&store))?;
        nodes.insert(id, node);
    }
    let led = serving(&nodes, "probe-1")?;
    for (id, node) in &nodes {
        let answer = run(node, "FLOW.ARCHIVE.STATUS", &[])?;
        if *id == led {
            assert_eq!(field(&answer?, "configured"), Term::Bool(true));
        } else {
            assert_eq!(answer, Err(ServiceError::Reroute), "member {id}");
        }
    }
    let leader = nodes.get(&led).ok_or("no leader")?;
    assert_eq!(
        call(|reply| leader.finalize_upgrade(reply))?,
        Ok(Ok(NEWEST))
    );
    policy(leader, "t", text("audit"))?;
    finish(leader, "t", "a", 1)?;
    until(leader, |told| Ok(count(told, "audit", "waiting")? == 1))?;
    Ok(())
}
