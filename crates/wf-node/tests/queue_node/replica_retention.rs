//! Retention removals in a replicated group (Wave 12A): the leader's sweep
//! logs one `Expire` at the front of a round, written into the same flat bytes
//! as the round's fast-path records. The followers, which only decode the
//! entry, remove the same Flows, and the member that leads after the leader's
//! loss agrees with them.

use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::time::{Duration, Instant};

use wf_application::commands::flow::{self, FlowService, Term};
use wf_node::composition::{QueueNode, QueueNodeConfig, Replica};

use super::replica::{MEMBERS, batch, config, peers, serving};
use super::{TestResult, call, create, directory};

const RETENTION_MS: u64 = 300;
const PATIENCE: Duration = Duration::from_secs(20);

/// Opens member `id` with a retention short enough to wait out.
fn open(path: &Path, id: u64, peers: &BTreeMap<u64, SocketAddr>) -> TestResult<QueueNode> {
    let address = peers.get(&id).ok_or("unknown member")?;
    let replica = Replica {
        id,
        peers: peers
            .iter()
            .map(|(id, address)| (*id, address.to_string()))
            .collect(),
        voter: true,
        listener: TcpListener::bind(address)?,
        snapshot_every: 0,
        keep_logs: 0,
        max_frame_bytes: wf_consensus::group::MAX_FRAME_BYTES,
    };
    let config = QueueNodeConfig {
        retention_ms: RETENTION_MS,
        ..config()
    };
    Ok(QueueNode::open_replicated(
        &path.join(format!("n{id}")),
        config,
        replica,
    )?)
}

/// What `node` answers for `id`'s state: `Nil` once the Flow is removed.
fn state_of(node: &QueueNode, id: &str) -> TestResult<Result<Term, String>> {
    let options = Term::Map(vec![(b"id".to_vec(), Term::text(id))]);
    let command = flow::parse("FLOW.GET", &options)?;
    let found = call(|reply| node.execute(command, reply))?;
    Ok(found
        .map(|flow| flow.get(b"state").cloned().unwrap_or(Term::Nil))
        .map_err(|error| format!("{error:?}")))
}

/// Reads `id` from `node` until its state is `wanted`, with a deadline.
fn wait_state(node: &QueueNode, id: &str, wanted: &Term) -> TestResult {
    let until = Instant::now() + PATIENCE;
    loop {
        let seen = state_of(node, id)?;
        if seen.as_ref() == Ok(wanted) {
            return Ok(());
        }
        if Instant::now() > until {
            return Err(format!("{id} never read as {wanted:?}, last {seen:?}").into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Creates `id` until it succeeds, which needs its old Flow removed.
fn recreate_within(node: &QueueNode, id: &str) -> TestResult {
    let until = Instant::now() + PATIENCE;
    while !create(node, &[id])?.iter().all(Result::is_ok) {
        if Instant::now() > until {
            return Err(format!("{id} was never removed").into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Ok(())
}

#[test]
fn a_leader_s_retention_removals_reach_its_followers_and_the_next_leader() -> TestResult {
    let path = directory("replica-retention")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let first = serving(&nodes, "probe-1")?;
    let leader = nodes.get(&first).ok_or("no leader")?;
    // The probe and eight more Flows complete together, then age past retention.
    let done = batch(leader, "r-", 8, 9)?;
    assert!(done.len() >= 8, "completed only {done:?}");
    let (again, gone) = done.split_at(done.len() / 2);
    // A read runs its shard's round, whose sweep removes the Flow once its retention
    // passed; a create takes the same round, so it follows the sweep's `Expire`.
    for id in gone {
        wait_state(leader, id, &Term::Nil)?;
    }
    for id in again {
        recreate_within(leader, id)?;
    }
    // The followers read the removals out of the round's bytes.
    for node in nodes
        .iter()
        .filter_map(|(member, node)| (*member != first).then_some(node))
    {
        for id in gone {
            wait_state(node, id, &Term::Nil)?;
        }
        for id in again {
            wait_state(node, id, &Term::text("queued"))?;
        }
    }
    // The leader's loss leaves a follower leading, with the same Flows.
    drop(nodes.remove(&first));
    let second = serving(&nodes, "probe-2")?;
    let next = nodes.get(&second).ok_or("no next leader")?;
    for id in gone {
        assert_eq!(state_of(next, id)?, Ok(Term::Nil), "{id}");
    }
    for id in again {
        assert_eq!(state_of(next, id)?, Ok(Term::text("queued")), "{id}");
    }
    assert!(nodes.values().all(|node| !node.poisoned()));
    Ok(())
}
