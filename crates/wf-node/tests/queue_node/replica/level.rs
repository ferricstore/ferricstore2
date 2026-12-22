//! A group's format level (ADR-047): it starts at the oldest, rises only once
//! every member answered that it reads the next, and every member keeps it,
//! through the log and through a snapshot.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use wf_application::commands::queue::ServiceError;
use wf_consensus::group::{NEWEST, OLDEST};
use wf_node::composition::{Levels, QueueNode};

use super::super::{TestResult, call, directory};
use super::{MEMBERS, batch, open_with, peers, serving, snapshotted};

fn levels(node: &QueueNode) -> TestResult<Levels> {
    Ok(call(|reply| node.format_levels(reply))??)
}

/// Waits until `node` holds level `level`.
fn holds(node: &QueueNode, level: u16) -> TestResult {
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        let active = levels(node)?.active;
        if active == level {
            return Ok(());
        }
        if Instant::now() > until {
            return Err(format!("level {active} is active, not {level}").into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_group_s_level_rises_once_every_member_answers_and_outlives_its_log() -> TestResult {
    let path = directory("replica-level")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open_with(&path, id, &peers, (20, true))?);
    }
    let leader = serving(&nodes, "probe-1")?;
    let away = MEMBERS
        .into_iter()
        .find(|id| *id != leader)
        .ok_or("no follower")?;

    // Every member reads the newest level; the group still writes the oldest.
    let node = nodes.get(&leader).ok_or("no leader")?;
    let found = levels(node)?;
    assert_eq!(found.active, OLDEST);
    assert!(found.newest.values().all(|newest| *newest == Some(NEWEST)));

    // A member that is down holds the raise back, by name.
    drop(nodes.remove(&away));
    let node = nodes.get(&leader).ok_or("no leader")?;
    match call(|reply| node.finalize_upgrade(reply))? {
        Err(ServiceError::Rejected(why)) => {
            assert!(why.contains(&format!("member {away}")), "{why}");
        }
        other => return Err(format!("raised with member {away} down: {other:?}").into()),
    }
    assert_eq!(levels(node)?.active, OLDEST);

    // Back, it raises; a member that does not lead does not decide it.
    nodes.insert(away, open_with(&path, away, &peers, (20, true))?);
    let leader = serving(&nodes, "probe-2")?;
    for (id, node) in &nodes {
        if *id != leader {
            let refused = call(|reply| node.finalize_upgrade(reply))?;
            assert_eq!(refused, Err(ServiceError::Reroute), "member {id}");
        }
    }
    let node = nodes.get(&leader).ok_or("no leader")?;
    assert_eq!(call(|reply| node.finalize_upgrade(reply))?, Ok(NEWEST));
    assert_eq!(
        call(|reply| node.finalize_upgrade(reply))?,
        Ok(NEWEST),
        "again"
    );
    for node in nodes.values() {
        holds(node, NEWEST)?;
    }

    // The members' logs go behind snapshots taken since; started again, each
    // holds the level its snapshot carries.
    for round in 0..12 {
        batch(node, &format!("s{round}-"), 5, 0)?;
    }
    for id in MEMBERS {
        if id != leader {
            snapshotted(&path, id)?;
        }
    }
    nodes.clear();
    for id in MEMBERS {
        nodes.insert(id, open_with(&path, id, &peers, (20, true))?);
    }
    let _leader = serving(&nodes, "probe-3")?;
    for node in nodes.values() {
        holds(node, NEWEST)?;
    }
    Ok(())
}
