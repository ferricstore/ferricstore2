//! A group whose members run short (ADR-060): the leader refuses new Flows
//! once a majority of the voters has no room for them, whichever they are,
//! and a member that runs short alone does not stop its group.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

use wf_application::commands::queue::{QueueService, ServiceError};
use wf_node::composition::{Guard, KeepFree, QueueNode, QueueNodeConfig};

use super::replica::{MEMBERS, config, peers, replica, serving};
use super::{TestResult, create_request, directory};

const PATIENCE: Duration = Duration::from_secs(20);

/// More free space than any disk has: there is nothing left at all.
const NOTHING_LEFT: Guard = Guard {
    memory: None,
    disk: KeepFree::Bytes(u64::MAX >> 1),
};

/// Opens member `id` as a voter that keeps to `guard`.
fn open(
    path: &Path,
    id: u64,
    peers: &BTreeMap<u64, SocketAddr>,
    guard: Guard,
) -> TestResult<QueueNode> {
    let config = QueueNodeConfig { guard, ..config() };
    let replica = replica(id, peers, (0, true))?;
    let node = QueueNode::open_replicated(&path.join(format!("n{id}")), config, replica)?;
    Ok(node)
}

/// Opens the group's members, those of `short` with nothing left.
fn group(path: &Path, short: &[u64]) -> TestResult<BTreeMap<u64, QueueNode>> {
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        let guard = if short.contains(&id) {
            NOTHING_LEFT
        } else {
            Guard::default()
        };
        nodes.insert(id, open(path, id, &peers, guard)?);
    }
    Ok(nodes)
}

/// Member `to` once it leads: the first one formed the group.
fn led_by(nodes: &BTreeMap<u64, QueueNode>, to: u64) -> TestResult<&QueueNode> {
    let node = nodes.get(&to).ok_or("no such member")?;
    let end = Instant::now() + PATIENCE;
    while !node.leads() {
        if Instant::now() > end {
            return Err("it never led".into());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(node)
}

/// What `node` answers a new Flow.
fn asked(node: &QueueNode, id: &str) -> TestResult<Result<(), ServiceError>> {
    let (sender, answer) = std::sync::mpsc::channel();
    let reply = Box::new(move |outcomes: Result<Vec<_>, ServiceError>| {
        let first = outcomes.map(|mut outcomes| outcomes.pop());
        // The test may have given up.
        let _told = sender.send(first);
    });
    node.create(create_request(&[id]), reply);
    match answer.recv_timeout(PATIENCE)? {
        Ok(outcome) => Ok(outcome.ok_or("no outcome")?),
        Err(error) => Ok(Err(error)),
    }
}

/// Whether `node` refuses a new Flow as busy.
fn refuses(node: &QueueNode, id: &str) -> TestResult<bool> {
    match asked(node, id)? {
        Ok(()) => Ok(false),
        Err(ServiceError::Busy) => Ok(true),
        Err(other) => Err(format!("{other:?}").into()),
    }
}

#[test]
fn a_leader_with_room_refuses_new_flows_once_most_members_have_none() -> TestResult {
    let path = directory("replica-pressure-most")?;
    // Member 1 forms the group and leads first.
    let nodes = group(&path, &[2, 3])?;
    let leader = led_by(&nodes, 1)?;
    let end = Instant::now() + PATIENCE;
    let mut at = 0;
    while !refuses(leader, &format!("f{at}"))? {
        assert!(Instant::now() < end, "it went on taking them");
        at += 1;
        std::thread::sleep(Duration::from_millis(20));
    }
    let told = leader.measure();
    let short = [("memory", false), ("disk", false), ("group", true)];
    assert_eq!(told.short, short);
    let others = told.group.map(|group| group.others).unwrap_or_default();
    let levels: Vec<_> = others.iter().map(|one| Some(one.left?.disk)).collect();
    assert_eq!(levels, [Some(5); 2], "{others:?}");
    Ok(())
}

#[test]
fn a_leader_with_no_room_hands_on_to_a_member_that_has_some() -> TestResult {
    let path = directory("replica-pressure-hands-on")?;
    let nodes = group(&path, &[1])?;
    let first = led_by(&nodes, 1)?;
    assert!(refuses(first, "f0")?);
    let end = Instant::now() + 2 * PATIENCE;
    while first.leads() {
        assert!(Instant::now() < end, "it went on leading");
        std::thread::sleep(Duration::from_millis(50));
    }
    let next = serving(&nodes, "probe")?;
    assert_ne!(next, 1);
    let leader = nodes.get(&next).ok_or("no such member")?;
    for at in 1..50 {
        assert!(!refuses(leader, &format!("f{at}"))?, "refused f{at}");
    }
    assert_eq!(asked(first, "f50")?, Err(ServiceError::Reroute));
    Ok(())
}

#[test]
fn a_group_goes_on_while_one_member_has_no_room() -> TestResult {
    let path = directory("replica-pressure-one")?;
    let nodes = group(&path, &[3])?;
    let leader = led_by(&nodes, 1)?;
    assert_eq!(serving(&nodes, "probe")?, 1);
    let end = Instant::now() + Duration::from_secs(2);
    let mut at = 0;
    while Instant::now() < end {
        assert!(!refuses(leader, &format!("f{at}"))?, "refused f{at}");
        at += 1;
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

#[test]
fn a_follower_with_no_room_sends_clients_to_the_leader() -> TestResult {
    let path = directory("replica-pressure-follower")?;
    let nodes = group(&path, &[3])?;
    led_by(&nodes, 1)?;
    let follower = nodes.get(&3).ok_or("no such member")?;
    assert_eq!(asked(follower, "f")?, Err(ServiceError::Reroute));
    Ok(())
}
