//! A replicated node stops wherever it is dropped (ADR-018): a node
//! dropped on a thread of another Tokio runtime (the binary drops it on
//! its own runtime once a lost round stopped it) stops its member and its
//! runtime without blocking on either from inside that runtime, so the
//! process exits with its lost-round status instead of a panic. A member
//! that does not start says why, and so does one whose stores do not open.

use std::collections::BTreeMap;

use wf_storage::log::{EntryLog, GroupLogLimits};

use super::replica::{MEMBERS, open, peers, serving};
use super::{TestResult, directory};

#[test]
fn a_node_dropped_inside_another_runtime_stops() -> TestResult {
    let path = directory("replica-stop")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let leader = serving(&nodes, "probe")?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    for (_, node) in std::mem::take(&mut nodes) {
        runtime.block_on(async move { drop(node) });
    }
    // Every member stopped: each listed address is free again.
    for id in MEMBERS {
        let address = peers.get(&id).ok_or("unknown member")?;
        std::net::TcpListener::bind(address)?;
    }
    assert!(MEMBERS.contains(&leader));
    Ok(())
}

/// A member that does not start says why: one under stress stopped on
/// "the group member did not start" and nothing more.
#[test]
fn a_member_that_does_not_start_says_why() -> TestResult {
    let path = directory("replica-start")?;
    let peers = peers()?;
    // Its log holds a vote it cannot read.
    std::fs::create_dir_all(path.join("n1"))?;
    let log = EntryLog::open(&path.join("n1").join("group"), GroupLogLimits::default())?;
    log.save_vote(b"no vote")?;
    log.close();
    drop(log);
    let Err(error) = open(&path, 1, &peers) else {
        return Err("a member whose vote does not read started".into());
    };
    assert!(error.to_string().contains("malformed vote"), "{error}");
    Ok(())
}

/// A member whose entry log or snapshot files do not open says which and
/// where (a file stands where its directory belongs); the snapshot files
/// also say the system's reason.
#[test]
fn a_member_whose_stores_do_not_open_says_why() -> TestResult {
    let peers = peers()?;
    for store in ["group", "group-snapshots"] {
        let path = directory("replica-stores")?;
        std::fs::create_dir_all(path.join("n1"))?;
        std::fs::write(path.join("n1").join(store), b"not a directory")?;
        let Err(error) = open(&path, 1, &peers) else {
            return Err(format!("a member whose {store} is a file started").into());
        };
        let text = error.to_string();
        assert!(text.contains(&format!("n1/{store}")), "{text}");
        assert!(store == "group" || text.contains("os error"), "{text}");
    }
    Ok(())
}
