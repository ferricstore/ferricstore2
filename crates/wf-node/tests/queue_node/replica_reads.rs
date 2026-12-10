//! Reads on any member (ADR-018): a follower answers a read-only command
//! once it applied everything the leader had committed when the read
//! arrived, so it sees every write the leader acknowledged before; writes
//! still go to the leader.

use std::collections::BTreeMap;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use wf_application::commands::flow::{self, FlowCommand, FlowService, Term};
use wf_application::commands::queue::ServiceError;
use wf_node::composition::QueueNode;

use wf_test_support::ports::loopback;

use super::replica::{MEMBERS, open, peers, serving};
use super::{TestResult, call, directory};

fn object(entries: Vec<(&str, Term)>) -> Term {
    Term::Map(
        entries
            .into_iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value))
            .collect(),
    )
}

fn run(
    node: &QueueNode,
    name: &str,
    entries: Vec<(&str, Term)>,
) -> TestResult<Result<Term, ServiceError>> {
    let command = flow::parse(name, &object(entries))?;
    call(|reply| node.execute(command, reply))
}

pub(super) fn create(node: &QueueNode, id: &str) -> TestResult<Result<Term, ServiceError>> {
    run(
        node,
        "FLOW.CREATE",
        vec![
            ("id", Term::text(id)),
            ("type", Term::text("reads")),
            ("partition_key", Term::text("p")),
            ("state", Term::text("ready")),
        ],
    )
}

pub(super) fn state(node: &QueueNode, id: &str) -> TestResult<Result<Term, ServiceError>> {
    let found = run(
        node,
        "FLOW.GET",
        vec![("id", Term::text(id)), ("partition_key", Term::text("p"))],
    )?;
    Ok(found.map(|flow| flow.get(b"state").cloned().unwrap_or(Term::Nil)))
}

/// The SDK failover test's query.
fn query() -> TestResult<FlowCommand> {
    let query = "FROM runs WHERE partition_key = @partition AND type = @type \
                 AND state = @state ORDER BY updated_at_ms ASC LIMIT 100 RETURN RECORDS";
    let entries = vec![
        ("version", Term::text("FQL1")),
        ("query", Term::text(query)),
        (
            "params",
            object(vec![
                ("partition", Term::text("p")),
                ("type", Term::text("reads")),
                ("state", Term::text("ready")),
            ]),
        ),
    ];
    Ok(flow::parse("FLOW.QUERY", &object(entries))?)
}

fn records(result: Result<Term, ServiceError>) -> Result<usize, ServiceError> {
    result.map(|term| match term.get(b"records") {
        Some(Term::List(records)) => records.len(),
        _ => 0,
    })
}

fn queried(node: &QueueNode) -> TestResult<Result<usize, ServiceError>> {
    let command = query()?;
    Ok(records(call(|reply| node.execute(command, reply))?))
}

#[test]
fn a_follower_answers_reads_with_every_acknowledged_write() -> TestResult {
    let path = directory("replica-reads")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let led = serving(&nodes, "probe")?;
    let leader = nodes.get(&led).ok_or("no leader")?;
    let mut written = 0;
    for (id, follower) in nodes.iter().filter(|(id, _)| **id != led) {
        for round in 0..10 {
            let flow = format!("r{id}-{round}");
            create(leader, &flow)??;
            written += 1;
            // At once: the follower's read waits for what the leader had
            // committed, so it sees the write just acknowledged.
            assert_eq!(state(follower, &flow)?, Ok(Term::text("ready")));
            assert_eq!(queried(follower)?, Ok(written));
        }
        assert_eq!(
            create(follower, &format!("w{id}"))?,
            Err(ServiceError::Reroute)
        );
    }
    Ok(())
}

/// A member that cannot reach a quorum answers no read, rather than one
/// that may miss writes a new leader acknowledged since: with the leader
/// and another member gone, the last one refuses as not led here.
#[test]
fn a_member_without_a_quorum_answers_no_read() -> TestResult {
    let path = directory("replica-reads-alone")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let led = serving(&nodes, "probe")?;
    create(nodes.get(&led).ok_or("no leader")?, "kept")??;
    let alone = MEMBERS
        .into_iter()
        .find(|id| *id != led)
        .ok_or("no follower")?;
    let last = nodes.remove(&alone).ok_or("no follower")?;
    assert_eq!(state(&last, "kept")?, Ok(Term::text("ready")));
    nodes.clear();
    assert_eq!(state(&last, "kept")?, Err(ServiceError::Reroute));
    assert_eq!(queried(&last)?, Err(ServiceError::Reroute));
    Ok(())
}

/// A read that arrives before its member knows a leader (an election under
/// way, or the elected leader's first heartbeat not there yet) waits for
/// one for up to 5 s, as a role change does (ADR-020), rather than refusing
/// at once: member 1 opens alone, the read arrives, then the others open
/// and the group elects a leader. Refused after that wait, the group took
/// longer to open and elect (a loaded machine): a wait that ran out.
#[test]
fn a_read_waits_for_its_member_to_know_a_leader() -> TestResult {
    let path = directory("replica-reads-unled")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    let first = open(&path, 1, &peers)?;
    let (sender, answer) = mpsc::channel();
    let asked = Instant::now();
    first.execute(
        query()?,
        Box::new(move |result| {
            let _delivered = sender.send(result);
        }),
    );
    nodes.insert(1, first);
    for id in [2, 3] {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let answered = records(answer.recv_timeout(Duration::from_secs(20))?);
    if answered == Err(ServiceError::Reroute) && asked.elapsed() >= Duration::from_secs(5) {
        return Err("no leader".into());
    }
    assert_eq!(answered, Ok(0));
    Ok(())
}

/// A read whose member knows a leader that stopped, or that no longer
/// leads, asks again until the group elects another and that one answers,
/// as a role change asks again (ADR-020): the leader stops right after a
/// write, and a follower's read must still see the write. Refused after
/// the 5 s wait, the election took longer (a loaded machine).
#[test]
fn a_read_asks_again_when_its_leader_stops() -> TestResult {
    let path = directory("replica-reads-moved")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let led = serving(&nodes, "probe")?;
    create(nodes.get(&led).ok_or("no leader")?, "kept")??;
    let follower = MEMBERS
        .into_iter()
        .find(|id| *id != led)
        .ok_or("no follower")?;
    drop(nodes.remove(&led));
    let asked = Instant::now();
    let read = state(nodes.get(&follower).ok_or("no follower")?, "kept")?;
    if read == Err(ServiceError::Reroute) && asked.elapsed() >= Duration::from_secs(5) {
        return Err("no leader".into());
    }
    assert_eq!(read, Ok(Term::text("ready")));
    Ok(())
}

/// A leader cut off from the others answers no read it cannot confirm it
/// still leads: the two followers stop and open again on other addresses,
/// so the old leader and they no longer reach each other; they elect a
/// leader of their own, which takes a write. A read on the old leader must
/// then see that write or refuse as not led here, never answer without it.
#[test]
fn a_leader_cut_off_from_the_others_answers_no_stale_read() -> TestResult {
    let path = directory("replica-reads-cut-off")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let led = serving(&nodes, "probe")?;
    let old = nodes.remove(&led).ok_or("no leader")?;
    create(&old, "kept")??;
    nodes.clear();
    let mut elsewhere = BTreeMap::new();
    for id in MEMBERS {
        elsewhere.insert(id, loopback()?);
    }
    for id in MEMBERS.into_iter().filter(|id| *id != led) {
        nodes.insert(id, open(&path, id, &elsewhere)?);
    }
    let new = serving(&nodes, "probe-after")?;
    create(nodes.get(&new).ok_or("no new leader")?, "fresh")??;
    let read = state(&old, "fresh")?;
    assert!(
        read == Ok(Term::text("ready")) || read == Err(ServiceError::Reroute),
        "the cut-off leader answered {read:?} after member {new} took the write"
    );
    Ok(())
}
