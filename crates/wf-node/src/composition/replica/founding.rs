//! Founding a group with a lone node's data (ADR-052): the member that finds
//! it waits until every other one says that it holds nothing, writes the data
//! as the snapshot the group starts with, and removes the lone node's files.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use tokio::runtime::Handle;
use wf_consensus::group::{Others, found, others};
use wf_ports::consensus::log::{Capture, ReplicatedMachine, SnapshotStore};
use wf_storage::backup::Founding;
use wf_storage::snapshot::files::group::GroupSnapshots;

use crate::composition::{NodeError, QueueNode, QueueNodeConfig};
use crate::supervision::shard::Request;
use crate::supervision::shard::role::Role;

use super::Replica;
use super::machine::Replicas;

/// How long the member waits before it asks the others again.
const AGAIN: Duration = Duration::from_millis(500);
/// How often it says which it waits for.
const TELL: Duration = Duration::from_secs(10);

fn unfounded(error: &dyn std::fmt::Display) -> NodeError {
    NodeError::Directory(format!(
        "the group is not founded with the data directory: {error}"
    ))
}

/// Founds `replica`'s group with the lone node's data in `directory`, or ends
/// a founding that stopped; returns once the directory is the member's. The
/// members' addresses are asked on `runtime`, for as long as one of them does
/// not answer.
pub(super) fn settle(
    directory: &Path,
    config: QueueNodeConfig,
    replica: &Replica,
    runtime: &Handle,
) -> Result<(), NodeError> {
    let snapshots = GroupSnapshots::open(&directory.join("group-snapshots"))
        .map_err(|error| unfounded(&error))?
        .with_unsynced(config.guard.unsynced());
    let written = snapshots.adopted().map_err(|error| unfounded(&error))?;
    if written.is_none() {
        let voters = voters(directory, replica, runtime)?;
        let begun = Founding::begin(directory).map_err(|error| unfounded(&error))?;
        write(directory, config, (snapshots, &voters))?;
        begun.finish().map_err(|error| unfounded(&error))?;
        tracing::info!("founded the group with the lone node's data, voters {voters:?}");
        return Ok(());
    }
    // The data is there; what is left of the lone node's files goes.
    Founding::begin(directory)
        .and_then(Founding::finish)
        .map_err(|error| unfounded(&error))
}

/// The voters of the group to be founded, once every other member said that it
/// holds nothing.
fn voters(
    directory: &Path,
    replica: &Replica,
    runtime: &Handle,
) -> Result<BTreeSet<u64>, NodeError> {
    let shown = directory.display();
    let not = |why: &str| {
        Err(NodeError::Directory(format!(
            "the data directory {shown} holds a lone node's data, and {why}"
        )))
    };
    if !replica.voter {
        return not("this member does not vote: only one that does founds its group with it");
    }
    let mut told: Option<Instant> = None;
    loop {
        match others(runtime, &replica.peers, replica.id) {
            Others::Empty(voters) => return Ok(voters),
            Others::Holding(member) => {
                return not(&format!(
                    "member {member} holds the data of a group: start this one on an empty \
                     directory to join it"
                ));
            }
            Others::Older(member) => {
                return not(&format!(
                    "member {member} runs a release that does not read it: upgrade that one first"
                ));
            }
            Others::Silent(members) => {
                if told.is_none_or(|told| told.elapsed() >= TELL) {
                    tracing::info!(
                        "{shown} holds a lone node's data, which founds the group once every \
                         member answers that it holds none; waiting for {members:?}, each on an \
                         empty directory"
                    );
                    told = Some(Instant::now());
                }
                std::thread::sleep(AGAIN);
            }
        }
    }
}

/// Writes the lone node's data in `directory` into `snapshots`.
fn write(
    directory: &Path,
    config: QueueNodeConfig,
    (snapshots, voters): (GroupSnapshots, &BTreeSet<u64>),
) -> Result<(), NodeError> {
    let held = QueueNodeConfig {
        snapshot_segments: 0,
        schedule_poll: None,
        held: true,
        ..config
    };
    let node = QueueNode::opened(directory, held, (None, None))?;
    let router = node.router.as_ref().ok_or(NodeError::Stopped)?;
    // The finished Flows the lone node's own snapshots name are in files the
    // group does not read: each shard exports every one it keeps.
    for shard in 0..router.shards.len() {
        router.send(shard, Request::ForgetParts);
    }
    let machine = Replicas {
        router: Arc::downgrade(router),
        role: Role::follower(),
    };
    let (told, captured) = mpsc::channel();
    machine.snapshot(Box::new(move |capture| {
        // Nobody waits only when the node stopped.
        let _told = told.send(capture);
    }));
    let capture: Box<dyn Capture> = captured
        .recv()
        .map_err(|_| NodeError::Capture)?
        .map_err(|error| unfounded(&error))?;
    let store: Arc<dyn SnapshotStore> = Arc::new(snapshots);
    found(&store, voters, capture).map_err(|error| unfounded(&error))
}
