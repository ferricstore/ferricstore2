//! A leader told to stop hands leadership on first (ADR-034), as etcd,
//! `CockroachDB`, Redpanda and `YugabyteDB` do: it takes no more writes, waits
//! until every round it decided is committed, and hands leadership to the
//! most up-to-date voter, so its group does not wait out an election. No
//! round it decided is refused (a refused round would stop it), every
//! acknowledged change stays, and its clients are sent to the new leader.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{CreateFlows, QueueService, ServiceError};
use wf_node::composition::QueueNode;

use super::replica::{MEMBERS, open, peers, serving};
use super::{TestResult, call, directory, flow as new_flow};

const WAIT: Duration = Duration::from_secs(10);

fn create(node: &QueueNode, id: &str) -> TestResult<Result<(), ServiceError>> {
    let request = CreateFlows {
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        run_at_ms: None,
        priority: 0,
        flows: vec![new_flow(id)],
    };
    Ok(call(|reply| node.create(request, reply))?.map(drop))
}

fn present(node: &QueueNode, id: &str) -> TestResult<bool> {
    let options = Term::Map(vec![(b"id".to_vec(), Term::text(id))]);
    let command = flow::parse("FLOW.GET", &options)?;
    Ok(!matches!(
        call(|reply| node.execute(command, reply))??,
        Term::Nil
    ))
}

/// Creates Flows on `node` until `stop`: the ids acknowledged, and every
/// refusal.
fn writing(node: &QueueNode, stop: &AtomicBool) -> TestResult<(Vec<String>, Vec<ServiceError>)> {
    let (mut acknowledged, mut refused) = (Vec::new(), Vec::new());
    for at in 0_u64.. {
        if stop.load(Ordering::Acquire) {
            break;
        }
        let id = format!("w{at}");
        match create(node, &id)? {
            Ok(()) => acknowledged.push(id),
            Err(error) => refused.push(error),
        }
    }
    Ok((acknowledged, refused))
}

#[test]
fn a_leader_told_to_stop_hands_leadership_on_while_it_is_written_to() -> TestResult {
    let path = directory("handover")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let first = serving(&nodes, "probe")?;
    let leader = nodes.get(&first).ok_or("leader missing")?;
    let stop = AtomicBool::new(false);
    let (handed, written) = std::thread::scope(|scope| {
        let writer = scope.spawn(|| writing(leader, &stop).map_err(|error| error.to_string()));
        std::thread::sleep(Duration::from_millis(200));
        let handed = leader.hand_over(WAIT);
        stop.store(true, Ordering::Release);
        (handed, writer.join())
    });
    let (acknowledged, refused) = written.map_err(|_| "the writer panicked")??;
    assert!(
        !leader.poisoned(),
        "a round it decided was refused: {:?}",
        leader.lost()
    );
    let second = handed.ok_or("no member took over")?;
    assert_ne!(second, first);
    assert_eq!(leader.leader(), Some(second));
    assert!(
        refused.iter().all(|error| *error == ServiceError::Reroute),
        "{refused:?}"
    );
    // It takes no more writes: its clients go to the new leader.
    assert_eq!(create(leader, "late")?, Err(ServiceError::Reroute));
    drop(nodes.remove(&first));
    let now = serving(&nodes, "probe-2")?;
    let new_leader = nodes.get(&now).ok_or("leader missing")?;
    assert!(!acknowledged.is_empty(), "nothing was written meanwhile");
    for id in &acknowledged {
        assert!(present(new_leader, id)?, "acknowledged {id} was lost");
    }
    Ok(())
}

#[test]
fn a_follower_or_a_lone_node_hands_nothing_on() -> TestResult {
    let path = directory("handover-follower")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let first = serving(&nodes, "probe")?;
    let (_, follower) = nodes
        .iter()
        .find(|(id, _)| **id != first)
        .ok_or("no follower")?;
    // A follower's stop leaves leadership where it is, at once.
    assert_eq!(follower.hand_over(WAIT), Some(first));
    let leader = nodes.get(&first).ok_or("leader missing")?;
    assert_eq!(leader.leader(), Some(first));
    assert_eq!(create(leader, "after")?, Ok(()));
    // A node on its own has no one to hand to.
    let lone = super::open(&directory("handover-lone")?, 2)?;
    assert_eq!(lone.hand_over(WAIT), None);
    Ok(())
}

/// The binary asks from a blocking thread of its own runtime (`main.rs`),
/// not of the member's: the hand-over waits on the member's runtime from
/// there (ADR-041, step 3).
#[test]
fn a_leader_asked_from_another_runtime_s_blocking_thread_hands_over() -> TestResult {
    let path = directory("handover-blocking")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let first = serving(&nodes, "probe")?;
    let leader = std::sync::Arc::new(nodes.remove(&first).ok_or("leader missing")?);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()?;
    let stepping = std::sync::Arc::clone(&leader);
    let handed = runtime.block_on(runtime.spawn_blocking(move || stepping.hand_over(WAIT)))?;
    let second = handed.ok_or("no member took over")?;
    assert_ne!(second, first);
    assert_eq!(leader.leader(), Some(second));
    Ok(())
}
