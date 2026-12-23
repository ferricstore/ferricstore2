//! A group founded with a lone node's data (ADR-052): every member has it, it
//! survives the founder, a stop at any step changes nothing, and a group that
//! has data of its own takes none.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::mpsc;
use std::time::Duration;

use wf_application::commands::flow::Term;
use wf_node::composition::{QueueNode, QueueNodeConfig};
use wf_storage::backup::{Founding, Kind, founding, kind};
use wf_test_support::ports::loopback;

use super::super::backup::get;
use super::super::{TestResult, create as create_all, directory, open_with as open_alone};
use super::directory::{finished, work};
use super::{MEMBERS, config, open, open_as, open_with, peers, serving};

type Peers = BTreeMap<u64, SocketAddr>;

/// A lone node's directory where member `id` of a group in `root` has its own,
/// with ten Flows finished in a snapshot and in cold files, ten waiting, and
/// one that only its log holds.
fn alone(root: &Path, id: u64) -> TestResult<Vec<String>> {
    let node = open_alone(&root.join(format!("n{id}")), config())?;
    let mut ids = work(&node)?;
    node.snapshot()?;
    assert!(create_all(&node, &["logged"])?.iter().all(Result::is_ok));
    ids.push("logged".to_owned());
    Ok(ids)
}

/// Opens `founder` while the others open, in either order.
fn opened(root: &Path, founder: u64, peers: &Peers) -> TestResult<BTreeMap<u64, QueueNode>> {
    let (told, opened) = mpsc::channel();
    let mut nodes = BTreeMap::new();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let node = open(root, founder, peers).map_err(|error| error.to_string());
            // The test ends when nobody waits.
            let _told = told.send(node);
        });
        std::thread::sleep(Duration::from_millis(200));
        for id in peers.keys().filter(|id| **id != founder) {
            nodes.insert(*id, open(root, *id, peers)?);
        }
        nodes.insert(founder, opened.recv()??);
        TestResult::Ok(())
    })?;
    Ok(nodes)
}

fn is_whole(node: &QueueNode, ids: &[String]) -> TestResult {
    assert_eq!(finished(node, ids)?, 10);
    Ok(())
}

/// The finished Flows a lone node's snapshots already name are founded too: a
/// node that starts keeps where they are and writes them no more.
#[test]
fn the_finished_flows_of_earlier_snapshots_are_founded() -> TestResult {
    let root = directory("founded-settled")?;
    let ids = alone(&root, 7)?;
    // Whatever shard count the lone node had, the group has its members'.
    for shards in [config().shards, 3] {
        let node = open_alone(&root.join("n7"), QueueNodeConfig { shards, ..config() })?;
        node.snapshot()?;
        is_whole(&node, &ids)?;
    }
    let peers = Peers::from([(7, loopback()?)]);
    let nodes = BTreeMap::from([(7, open(&root, 7, &peers)?)]);
    serving(&nodes, "probe")?;
    is_whole(nodes.get(&7).ok_or("the member")?, &ids)?;
    drop(nodes);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_group_founded_with_a_lone_nodes_data_has_it_on_every_member() -> TestResult {
    let root = directory("founded")?;
    let peers = peers()?;
    // The lowest member would form a group of nothing.
    let ids = alone(&root, 2)?;
    let mut nodes = opened(&root, 2, &peers)?;
    let led = serving(&nodes, "probe")?;
    is_whole(nodes.get(&led).ok_or("the leader")?, &ids)?;
    assert_eq!(kind(&root.join("n2"))?, Kind::Member);
    assert!(!founding(&root.join("n2")));
    assert!(!root.join("n2/stubs").exists());
    // Without the founder the others go on with its data.
    drop(nodes.remove(&2));
    let led = serving(&nodes, "without")?;
    let node = nodes.get(&led).ok_or("the next leader")?;
    is_whole(node, &ids)?;
    assert!(create_all(node, &["later"])?.iter().all(Result::is_ok));
    // It comes back as any member, and without the next leader is needed.
    nodes.insert(2, open(&root, 2, &peers)?);
    std::thread::sleep(Duration::from_millis(500));
    drop(nodes.remove(&led));
    let led = serving(&nodes, "back")?;
    let node = nodes.get(&led).ok_or("the last leader")?;
    is_whole(node, &ids)?;
    assert_ne!(get(node, "later")?, Term::Nil);
    drop(nodes);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_group_of_one_is_founded_and_reopens() -> TestResult {
    let root = directory("founded-one")?;
    let ids = alone(&root, 7)?;
    let peers = Peers::from([(7, loopback()?)]);
    for round in 0..3 {
        let nodes = BTreeMap::from([(7, open(&root, 7, &peers)?)]);
        serving(&nodes, &format!("probe-{round}"))?;
        let node = nodes.get(&7).ok_or("the member")?;
        is_whole(node, &ids)?;
        for earlier in 0..round {
            assert_ne!(get(node, &format!("probe-{earlier}"))?, Term::Nil);
        }
    }
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// Copies the directory `from` and everything in it to `to`.
fn copy(from: &Path, to: &Path) -> TestResult {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

#[test]
fn a_founding_that_stopped_at_any_step_goes_on() -> TestResult {
    let root = directory("founded-stopped")?;
    let ids = alone(&root, 7)?;
    let (data, before) = (root.join("n7"), root.join("before"));
    copy(&data, &before)?;
    let peers = Peers::from([(7, loopback()?)]);
    // Marked, and no more.
    drop(Founding::begin(&data)?);
    let refused = open_alone(&data, config()).err().ok_or("it opened")?;
    assert!(refused.to_string().contains("founded"), "{refused}");
    let first = |round: &str| -> TestResult {
        let nodes = BTreeMap::from([(7, open(&root, 7, &peers)?)]);
        serving(&nodes, round)?;
        is_whole(nodes.get(&7).ok_or("the member")?, &ids)
    };
    first("marked")?;
    assert!(!founding(&data));

    // The snapshot is there and the lone node's files are not gone, or not
    // all of them.
    for (round, left) in [
        ("written", ["log", "snapshots", "stubs"].as_slice()),
        ("half", ["stubs"].as_slice()),
        ("removed", [].as_slice()),
    ] {
        std::fs::remove_dir_all(&data)?;
        copy(&before, &data)?;
        first(&format!("{round}-before"))?;
        for store in ["group", "log", "snapshots", "stubs"] {
            let store = data.join(store);
            if store.exists() {
                std::fs::remove_dir_all(store)?;
            }
        }
        for store in left {
            copy(&before.join(store), &data.join(store))?;
        }
        drop(Founding::begin(&data)?);
        first(round)?;
        assert!(!founding(&data));
        assert_eq!(kind(&data)?, Kind::Member, "{round}");
    }
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// That `opened` was refused, and why.
fn refused(opened: TestResult<QueueNode>) -> TestResult<String> {
    match opened {
        Ok(_) => Err("the member started".into()),
        Err(error) => Ok(error.to_string()),
    }
}

#[test]
fn a_lone_nodes_data_is_not_given_to_a_group_that_has_its_own() -> TestResult {
    let root = directory("founded-late")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open_with(&root, id, &peers, (0, true))?);
    }
    serving(&nodes, "probe")?;
    drop(nodes.remove(&3));
    std::fs::remove_dir_all(root.join("n3"))?;
    let ids = alone(&root, 3)?;
    let why = refused(open(&root, 3, &peers))?;
    assert!(
        why.contains("member 1") || why.contains("member 2"),
        "{why}"
    );
    assert!(why.contains("holds"), "{why}");
    // It is still a lone node's, whole.
    assert_eq!(kind(&root.join("n3"))?, Kind::Alone);
    is_whole(&open_alone(&root.join("n3"), config())?, &ids)?;
    // And the group goes on with an empty directory there.
    std::fs::remove_dir_all(root.join("n3"))?;
    nodes.insert(3, open(&root, 3, &peers)?);
    let led = serving(&nodes, "again")?;
    let node = nodes.get(&led).ok_or("the leader")?;
    assert_ne!(get(node, "probe")?, Term::Nil);
    assert_eq!(get(node, "logged")?, Term::Nil);
    drop(nodes);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_member_that_does_not_vote_founds_no_group() -> TestResult {
    let root = directory("founded-replica")?;
    let ids = alone(&root, 1)?;
    let why = refused(open_as(&root, 1, &peers()?, false))?;
    assert!(why.contains("does not vote"), "{why}");
    is_whole(&open_alone(&root.join("n1"), config())?, &ids)?;
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn of_two_members_with_data_neither_founds_the_group() -> TestResult {
    let root = directory("founded-twice")?;
    let peers = Peers::from([(1, loopback()?), (2, loopback()?)]);
    for id in [1, 2] {
        alone(&root, id)?;
    }
    let (told, opened) = mpsc::channel();
    for id in [1, 2] {
        let (root, peers, told) = (root.clone(), peers.clone(), told.clone());
        // It waits for the other for good.
        let _waiting = std::thread::spawn(move || {
            let node = open(&root, id, &peers).map(drop);
            let _told = told.send(node.map_err(|error| error.to_string()));
        });
    }
    let outcome = opened.recv_timeout(Duration::from_secs(3));
    assert!(outcome.is_err(), "{outcome:?}");
    let kinds: BTreeSet<bool> = [1, 2]
        .into_iter()
        .map(|id| Ok(kind(&root.join(format!("n{id}")))? == Kind::Alone))
        .collect::<TestResult<_>>()?;
    assert_eq!(kinds, BTreeSet::from([true]));
    Ok(())
}
