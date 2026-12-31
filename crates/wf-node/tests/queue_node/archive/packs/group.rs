//! Packs of a group: its leader writes them, every member knows them, and the
//! next leader goes on where the last one stopped.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use wf_application::commands::queue::QueueService;
use wf_consensus::group::NEWEST;
use wf_node::composition::{ArchiveConfig, QueueNode};

use super::super::super::call;
use super::super::super::replica::{MEMBERS, open_with, peers, serving};
use super::super::aside::has;
use super::super::{Store, TestResult, archive, directory, finish, policy, text};
use super::{ids, packed, until_packed};

/// A group whose members each have the bucket by a client of their own.
pub(in super::super) struct Group {
    pub(in super::super) bucket: Arc<Store>,
    pub(in super::super) clients: BTreeMap<u64, Arc<Store>>,
    pub(in super::super) nodes: BTreeMap<u64, QueueNode>,
}

impl Group {
    pub(in super::super) fn new(name: &str) -> TestResult<Self> {
        let path = directory(name)?;
        let peers = peers()?;
        let bucket = Arc::new(Store::default());
        let mut clients = BTreeMap::new();
        let mut nodes = BTreeMap::new();
        for id in MEMBERS {
            let client = Arc::new(bucket.client());
            let mut node = open_with(&path, id, &peers, (0, true))?;
            node.archive_to(ArchiveConfig {
                max_wait: Duration::from_millis(1),
                abandoned_after: Duration::from_millis(1),
                ..archive(&client)
            })?;
            clients.insert(id, client);
            nodes.insert(id, node);
        }
        let group = Self {
            bucket,
            clients,
            nodes,
        };
        let leader = group.leader("probe-1")?.1;
        assert_eq!(
            call(|reply| leader.finalize_upgrade(reply))?,
            Ok(Ok(NEWEST))
        );
        policy(leader, "t", text("audit"))?;
        Ok(group)
    }

    pub(in super::super) fn leader(&self, probe: &str) -> TestResult<(u64, &QueueNode, &Store)> {
        let id = serving(&self.nodes, probe)?;
        let node = self.nodes.get(&id).ok_or("no leader")?;
        Ok((id, node, self.clients.get(&id).ok_or("no client")?))
    }
}

#[test]
fn a_leader_that_ends_in_the_middle_of_a_pack_loses_nothing() -> TestResult {
    let mut group = Group::new("archive-packs-group")?;
    let (led, leader, client) = group.leader("probe-2")?;
    finish(leader, "t", "a", 1)?;
    until_packed(leader, "audit", 1)?;
    let first = group.bucket.names();
    client.hold(Some(".fpi"));
    finish(leader, "t", "b", 1)?;
    assert!(client.holds());
    let mut names = group.bucket.names();
    names.retain(|name| !first.contains(name));
    let [half] = names.as_slice() else {
        return Err(format!("{names:?}").into());
    };
    for (id, node) in &group.nodes {
        assert!(!has(node, "a")? && has(node, "b")?, "member {id}");
    }

    drop(group.nodes.remove(&led));
    let (_, leader, _) = group.leader("probe-3")?;
    until_packed(leader, "audit", 2)?;
    let mut packed = ids(&packed(&group.bucket, "audit")?);
    packed.dedup();
    assert_eq!(packed, ["a", "b"]);
    assert!(!group.bucket.names().contains(half));
    for (id, node) in &group.nodes {
        assert!(!has(node, "b")?, "member {id}");
    }
    Ok(())
}

/// Its archiver may wait for the store long after it led.
#[test]
fn what_waits_is_told_by_the_leader_alone() -> TestResult {
    let group = Group::new("archive-packs-handed")?;
    let (led, leader, client) = group.leader("probe-2")?;
    client.hold(Some(".fpi"));
    finish(leader, "t", "a", 1)?;
    assert!(client.holds());
    let told = leader.measure().archive.ok_or("no archive")?;
    assert_eq!((told.waiting, told.failing), (1, false));
    let next = leader.hand_over(Duration::from_secs(10));
    assert!(next.is_some_and(|next| next != led));
    let told = leader.measure().archive.ok_or("no archive")?;
    assert_eq!((told.waiting, told.waiting_since), (0, None));
    client.hold(None);
    Ok(())
}

/// What it wrote cannot be stored in the log, and nobody waits for that.
#[test]
fn a_leader_without_its_group_stops_at_once() -> TestResult {
    let mut group = Group::new("archive-packs-alone")?;
    let (led, leader, client) = group.leader("probe-2")?;
    client.hold(Some(".fpi"));
    finish(leader, "t", "a", 1)?;
    assert!(client.holds());
    let alone = group.nodes.remove(&led).ok_or("no leader")?;
    let others = std::mem::take(&mut group.nodes);
    drop(others);
    let client = group.clients.get(&led).ok_or("no client")?;
    client.hold(None);
    let started = Instant::now();
    while group.bucket.names().len() < 2 && started.elapsed() < Duration::from_secs(20) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(group.bucket.names().len(), 2);
    let stopping = Instant::now();
    drop(alone);
    let took = stopping.elapsed();
    assert!(took < Duration::from_secs(10), "it stopped after {took:?}");
    Ok(())
}
