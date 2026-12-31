//! Reads on any member (ADR-018): a follower answers a read-only command
//! once it applied everything the leader had committed when the read
//! arrived, so it sees every write the leader acknowledged before; writes
//! still go to the leader.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use wf_application::commands::flow::{self, FlowCommand, FlowService, Term};
use wf_application::commands::queue::ServiceError;
use wf_node::composition::QueueNode;

use wf_test_support::ports::loopback;

use super::replica::{MEMBERS, open, peers, serving};
use super::{TestResult, call, directory};

mod policies;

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

fn spawn_storm_reader(
    target: Arc<QueueNode>,
    stop: Arc<AtomicBool>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        while !stop.load(Ordering::Acquire) {
            let _read = state(&target, "probe");
        }
    })
}

fn spawn_state_read(
    target: Arc<QueueNode>,
    id: &'static str,
) -> std::thread::JoinHandle<Result<Result<Term, ServiceError>, String>> {
    std::thread::spawn(move || state(&target, id).map_err(|error| error.to_string()))
}

/// Concurrent background reads on the leader and both followers must never
/// allow a post-write read to piggyback on an earlier in-flight `ReadIndex`
/// round and miss a write acknowledged before the read arrived.
#[test]
fn concurrent_writes_and_coalesced_reads_on_leader_and_followers_are_linearizable() -> TestResult {
    let path = directory("replica-reads-coalesced-lin")?;
    let peers = peers()?;
    let mut nodes: BTreeMap<u64, Arc<QueueNode>> = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, Arc::new(open(&path, id, &peers)?));
    }
    let probe_refs: BTreeMap<u64, &QueueNode> =
        nodes.iter().map(|(k, v)| (*k, v.as_ref())).collect();
    let led = serving_refs(&probe_refs, "probe")?;
    let leader = Arc::clone(nodes.get(&led).ok_or("no leader")?);
    let followers: Vec<Arc<QueueNode>> = nodes
        .iter()
        .filter(|(id, _)| **id != led)
        .map(|(_, node)| Arc::clone(node))
        .collect();

    // Background read storm keeping the coalescer continuously busy.
    let stop = Arc::new(AtomicBool::new(false));
    let mut storm = Vec::new();
    for target in std::iter::once(Arc::clone(&leader)).chain(followers.iter().cloned()) {
        for _ in 0..4 {
            storm.push(spawn_storm_reader(Arc::clone(&target), Arc::clone(&stop)));
        }
    }

    for round in 0..20 {
        let fid = format!("lin-{round}");
        create(&leader, &fid)??;
        // Every post-write read on leader and both followers must see `ready`.
        assert_eq!(state(&leader, &fid)?, Ok(Term::text("ready")));
        for follower in &followers {
            assert_eq!(state(follower, &fid)?, Ok(Term::text("ready")));
        }
    }

    stop.store(true, Ordering::Release);
    for handle in storm {
        let _joined = handle.join();
    }
    Ok(())
}

/// Helper locating the current leader across `&QueueNode` references.
fn serving_refs(nodes: &BTreeMap<u64, &QueueNode>, probe: &str) -> TestResult<u64> {
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        for (&id, node) in nodes {
            if create(node, probe)?.is_ok() {
                return Ok(id);
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Err("no leader served within 20s".into())
}

/// Sixteen concurrent coalesced reads hitting a partitioned former leader after
/// the remaining quorum commits `"fresh"` must all refuse with `Reroute` (or
/// see `"fresh"`), never returning stale `Nil`.
#[test]
fn concurrent_reads_on_partitioned_leader_all_refuse_without_stale_data() -> TestResult {
    let path = directory("replica-reads-cut-off-burst")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let led = serving(&nodes, "probe")?;
    let old = Arc::new(nodes.remove(&led).ok_or("no leader")?);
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

    let mut handles = Vec::new();
    for _ in 0..16 {
        handles.push(spawn_state_read(Arc::clone(&old), "fresh"));
    }
    for handle in handles {
        let read = handle.join().map_err(|_| "reader thread panicked")??;
        assert!(
            read == Ok(Term::text("ready")) || read == Err(ServiceError::Reroute),
            "cut-off leader returned stale {read:?}"
        );
    }
    Ok(())
}

/// Concurrent reads on a follower recover onto the newly elected leader when
/// the previous leader stops right after committing a write.
#[test]
fn follower_reads_coalesce_and_recover_on_leader_failover() -> TestResult {
    let path = directory("replica-reads-failover-burst")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let led = serving(&nodes, "probe")?;
    create(nodes.get(&led).ok_or("no leader")?, "kept")??;
    let follower_id = MEMBERS
        .into_iter()
        .find(|id| *id != led)
        .ok_or("no follower")?;
    drop(nodes.remove(&led));
    let follower = Arc::new(nodes.remove(&follower_id).ok_or("no follower")?);
    let asked = Instant::now();
    let mut handles = Vec::new();
    for _ in 0..8 {
        handles.push(spawn_state_read(Arc::clone(&follower), "kept"));
    }
    for handle in handles {
        let read = handle.join().map_err(|_| "reader thread panicked")??;
        if read == Err(ServiceError::Reroute) && asked.elapsed() >= Duration::from_secs(5) {
            return Err("no leader".into());
        }
        assert_eq!(read, Ok(Term::text("ready")));
    }
    Ok(())
}
