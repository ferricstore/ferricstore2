//! A member whose Raft core stopped by itself (ADR-046): `OpenRaft` stops
//! it for good on a fatal error, here a snapshot the member could not write
//! once its snapshot store's directory went. The member takes no more part
//! in its group, so its node says why and is not ready; the binary then
//! stops with a failure status, for its supervisor to start it again.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use super::super::{TestResult, directory};
use super::{MEMBERS, batch, open_with, peers, serving};

#[test]
fn a_member_whose_core_stopped_on_a_snapshot_it_could_not_write_says_why_and_is_not_ready()
-> TestResult {
    let path = directory("replica-core-stopped")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open_with(&path, id, &peers, (20, true))?);
    }
    let leader = serving(&nodes, "probe-1")?;
    let follower = MEMBERS
        .into_iter()
        .find(|id| *id != leader)
        .ok_or("no follower")?;
    let node = nodes.get(&follower).ok_or("no follower")?;
    assert_eq!(node.failed(), None, "its core runs");
    // Its snapshot store's directory goes and a file takes its place, so no
    // snapshot can be written there, whoever runs the test.
    let store = path.join(format!("n{follower}")).join("group-snapshots");
    std::fs::rename(&store, path.join(format!("n{follower}-snapshots-gone")))?;
    std::fs::write(&store, b"not a directory")?;
    let until = Instant::now() + Duration::from_secs(30);
    let mut round = 0;
    let reason = loop {
        if let Some(reason) = node.failed() {
            break reason;
        }
        if Instant::now() > until {
            return Err(format!("member {follower}'s core still runs").into());
        }
        // Through whichever member leads: the follower snapshots every 20
        // entries it applies.
        let prefix = format!("s{round}-");
        let _written = nodes
            .values()
            .any(|member| batch(member, &prefix, 5, 0).is_ok());
        round += 1;
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(
        !node.ready(),
        "a member whose core stopped is not ready: {reason}"
    );
    assert!(reason.contains("Snapshot"), "{reason}");
    Ok(())
}
