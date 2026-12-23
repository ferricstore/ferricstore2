//! A group's format level (ADR-047): it starts at the oldest, rises only once
//! every member answered that it reads the next, and every member keeps it,
//! through the log and through a snapshot.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use wf_application::commands::queue::{FormatLevels, HeldBack, QueueService};
use wf_consensus::group::{NEWEST, OLDEST};
use wf_node::composition::QueueNode;

use super::super::{TestResult, call, directory};
use super::{MEMBERS, batch, open_with, peers, serving, snapshotted};

fn levels(node: &QueueNode) -> TestResult<FormatLevels> {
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

/// Asserts that `node` (member `self_id`) refuses `finalize_upgrade` as
/// `HeldBack::NotLeader` and never redirects back to itself.
fn assert_not_leader(node: &QueueNode, self_id: u64, expected_leader: Option<u64>) -> TestResult {
    match call(|reply| node.finalize_upgrade(reply))? {
        Ok(Err(HeldBack::NotLeader(other))) => {
            assert_ne!(other, Some(self_id), "member {self_id} redirected to self");
            if let Some(expected) = expected_leader {
                assert!(
                    other.is_none() || other == Some(expected),
                    "member {self_id} named unexpected leader {other:?} (expected {expected})"
                );
            }
            Ok(())
        }
        other => Err(format!("member {self_id} answered {other:?}, not NotLeader").into()),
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

    // A member that is down holds the raise back on the leader, by name;
    // asking the other follower refuses as NotLeader immediately instead of
    // blaming the down peer via HeldBack::Silent.
    drop(nodes.remove(&away));
    let follower_id = MEMBERS
        .into_iter()
        .find(|id| *id != leader && *id != away)
        .ok_or("no live follower")?;
    let follower = nodes.get(&follower_id).ok_or("missing follower")?;
    assert_not_leader(follower, follower_id, Some(leader))?;
    let node = nodes.get(&leader).ok_or("no leader")?;
    match call(|reply| node.finalize_upgrade(reply))? {
        Ok(Err(held)) => assert_eq!(held, HeldBack::Silent(vec![away])),
        other => return Err(format!("raised with member {away} down: {other:?}").into()),
    }
    assert_eq!(levels(node)?.active, OLDEST);

    // Back, it raises; a member that does not lead does not decide it.
    nodes.insert(away, open_with(&path, away, &peers, (20, true))?);
    let leader = serving(&nodes, "probe-2")?;
    for (id, node) in &nodes {
        if *id != leader {
            assert_not_leader(node, *id, Some(leader))?;
        }
    }
    let node = nodes.get(&leader).ok_or("no leader")?;
    assert_eq!(call(|reply| node.finalize_upgrade(reply))?, Ok(Ok(NEWEST)));
    assert_eq!(
        call(|reply| node.finalize_upgrade(reply))?,
        Ok(Ok(NEWEST)),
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

    // After leadership hand-over, asking the stepped-down leader to finalize
    // refuses as NotLeader and never redirects back to itself.
    let old_leader = serving(&nodes, "probe-4")?;
    let stepping = nodes.get(&old_leader).ok_or("no leader")?;
    let next_leader = stepping.hand_over(Duration::from_secs(10));
    assert_ne!(next_leader, Some(old_leader));
    assert_not_leader(stepping, old_leader, None)
}

/// A new group has no older release to go back to: the member that formed
/// it raises it. A member started on a group that was there already never
/// does.
#[test]
fn the_member_that_forms_a_group_raises_it_and_no_other_start_does() -> TestResult {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    let settle = |nodes: &BTreeMap<u64, QueueNode>| {
        let settled = async {
            for node in nodes.values() {
                node.raise_new_group().await;
            }
        };
        runtime.block_on(async { tokio::time::timeout(Duration::from_secs(20), settled).await })
    };
    for raised in [true, false] {
        let path = directory("replica-new-group")?;
        let peers = peers()?;
        let mut nodes = BTreeMap::new();
        for id in MEMBERS {
            nodes.insert(id, open_with(&path, id, &peers, (0, true))?);
        }
        if !raised {
            // Nobody settles it before its members start again.
            let _leader = serving(&nodes, "probe-1")?;
            nodes.clear();
            for id in MEMBERS {
                nodes.insert(id, open_with(&path, id, &peers, (0, true))?);
            }
        }
        settle(&nodes)?;
        let _leader = serving(&nodes, "probe-2")?;
        for node in nodes.values() {
            holds(node, if raised { NEWEST } else { OLDEST })?;
        }
    }
    Ok(())
}
