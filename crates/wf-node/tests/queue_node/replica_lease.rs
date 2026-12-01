//! A leader that no quorum acknowledged within its lease holds its rounds
//! (ADR-018): `OpenRaft` refuses a leader's writes once its lease lapsed,
//! and the leader's shards had already applied a refused round, so the
//! node stopped. Without both followers for longer than the lease, a
//! leader's round now waits for one of them and commits. A member cut off
//! from the leader asks the others before it stands (pre-vote), so it does
//! not unseat a leader they still hear once it is back.

use std::collections::BTreeMap;
use std::net::TcpListener;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use wf_application::commands::queue::{CreateFlows, QueueService};
use wf_node::composition::QueueNode;

use super::replica::{MEMBERS, open, peers, serving};
use super::{TestResult, directory, flow};

#[test]
fn a_leader_without_a_quorum_holds_its_rounds_until_one_returns() -> TestResult {
    let path = directory("replica-lease")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let a = serving(&nodes, "probe-a")?;
    let leader = nodes.remove(&a).ok_or("no a")?;
    let followers: Vec<u64> = nodes.keys().copied().collect();
    nodes.clear();
    // Longer than the leader's lease (one second): no quorum acknowledged
    // it since.
    std::thread::sleep(Duration::from_secs(2));
    let request = CreateFlows {
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        run_at_ms: None,
        priority: 0,
        flows: vec![flow("held")],
    };
    let (sender, receiver) = mpsc::channel();
    leader.create(
        request,
        Box::new(move |outcome| {
            // The test may have stopped waiting.
            let _sent = sender.send(outcome);
        }),
    );
    let back = followers.first().copied().ok_or("no follower")?;
    nodes.insert(back, open(&path, back, &peers)?);
    let created = receiver.recv_timeout(Duration::from_secs(20))?;
    assert!(created.is_ok(), "{created:?}");
    assert!(!leader.poisoned());
    Ok(())
}

/// The term member `id` knows, and the leader it knows.
fn route(nodes: &BTreeMap<u64, QueueNode>, id: u64) -> TestResult<(Option<u64>, u64)> {
    let route = nodes
        .get(&id)
        .ok_or("no member")?
        .route()
        .ok_or("not replicated")?;
    Ok((route.leader, route.term))
}

/// A member cut off from the leader for longer than its election timeout
/// stood for election in a higher term; the others, still hearing the
/// leader, refused it, but once it was back the leader stepped down at its
/// first append to it, and the rounds the leader had in flight were lost
/// (the node stopped). It now asks the others first (pre-vote), and they
/// refuse without its term rising, so the leader leads on in its term.
#[test]
fn a_member_cut_off_from_the_leader_does_not_unseat_it_once_back() -> TestResult {
    let path = directory("replica-cut-off")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let a = serving(&nodes, "probe-a")?;
    let (_, term) = route(&nodes, a)?;
    let c = MEMBERS.iter().copied().find(|id| *id != a).ok_or("no c")?;
    drop(nodes.remove(&c));
    // Reopened on another address, C reaches the others and they do not
    // reach it, for longer than its election timeout (a second at most).
    let mut elsewhere = peers.clone();
    elsewhere.insert(c, TcpListener::bind("127.0.0.1:0")?.local_addr()?);
    let cut_off = open(&path, c, &elsewhere)?;
    std::thread::sleep(Duration::from_secs(3));
    drop(cut_off);
    nodes.insert(c, open(&path, c, &peers)?);
    // Back, C follows a leader once one reaches it.
    let until = Instant::now() + Duration::from_secs(20);
    while route(&nodes, c)?.0.is_none() && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(50));
    }
    let led = serving(&nodes, "probe-b")?;
    assert_eq!((led, route(&nodes, led)?.1), (a, term));
    assert!(!nodes.get(&a).ok_or("no a")?.poisoned());
    Ok(())
}
