//! How a member stops by itself (ADR-046). One whose Raft core stopped for
//! good, here on a snapshot it could not write once its snapshot store's
//! directory went, takes no more part in its group: it exits with status 1
//! and says why, so its supervisor starts it again and a history counts it
//! a fault. A lost round's stop exits with 75 (`group::POISONED`) instead.

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::TestResult;
use crate::commands;
use crate::group::{Group, Kind, MEMBERS};

/// What the node says as it stops once its Raft core stopped by itself.
const SAYS: &str = "the group's consensus core stopped";

#[test]
fn a_member_whose_core_stopped_exits_with_status_1_and_says_why() -> TestResult {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let root =
        std::env::temp_dir().join(format!("wf-histories-core-{}-{nanos}", std::process::id()));
    let mut group = Group::start(&root, &Kind::Processes, Duration::from_secs(600))?;
    let outcome = stops_by_itself(&mut group);
    drop(group);
    match &outcome {
        Ok(()) => fs::remove_dir_all(&root)?,
        Err(_) => println!("kept in {}", root.display()),
    }
    outcome
}

fn stops_by_itself(group: &mut Group) -> TestResult {
    let mut leader = group
        .await_leader(Duration::from_secs(30))
        .ok_or("no member leads")?;
    let follower = (0..MEMBERS)
        .find(|index| *index != leader)
        .ok_or("no follower")?;
    let (dir, log) = group.files(follower)?;
    let log = log.to_path_buf();
    break_store(&dir.join("group-snapshots"))?;
    let until = Instant::now() + Duration::from_secs(60);
    let mut created = 0_u64;
    let status = loop {
        if let Some(status) = group.exited(follower)? {
            break status;
        }
        if Instant::now() > until {
            return Err(format!("m{} still runs", follower + 1).into());
        }
        // A round each: the follower snapshots every 300 it applies.
        let port = *group.http_ports().get(leader).ok_or("no port")?;
        let answer = commands::create(port, &format!("p0-c-{created}"));
        created += 1;
        if answer.outcome.done().is_none() {
            leader = group
                .await_leader(Duration::from_secs(10))
                .unwrap_or(leader);
        }
    };
    let said = fs::read_to_string(&log)?;
    assert_eq!(status.code(), Some(1), "after {created} creates: {said}");
    assert!(said.contains(SAYS), "{said}");
    Ok(())
}

/// Puts a file where the snapshot store's directory was: no snapshot can be
/// written there, whoever runs the test.
fn break_store(store: &Path) -> TestResult {
    fs::rename(store, store.with_extension("gone"))?;
    fs::write(store, b"not a directory")?;
    Ok(())
}
