//! A replicated node stops wherever it is dropped (ADR-018): a node
//! dropped on a thread of another Tokio runtime (the binary drops it on
//! its own runtime once a lost round stopped it) stops its member and its
//! runtime without blocking on either from inside that runtime, so the
//! process exits with its lost-round status instead of a panic.

use std::collections::BTreeMap;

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
