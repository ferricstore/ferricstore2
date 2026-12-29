//! What a member is opened with: its log, its snapshot files and what its
//! group's member is told of it.

use std::path::Path;
use std::sync::Arc;

use wf_consensus::group::{ELECTION_TIMEOUT, MemberConfig};
use wf_storage::log::{ENTRY_WINDOW_BYTES, EntryLog};
use wf_storage::snapshot::files::group::GroupSnapshots;

use super::Replica;
use crate::composition::snapshot::Keep;
use crate::composition::{NodeError, QueueNodeConfig};
use crate::supervision::pressure::{self, Pressure};
use crate::supervision::shard::role::Role;
use crate::supervision::shard::sink::Backlog;

/// Opens the member's log and its snapshot files.
pub(super) fn stores(
    directory: &Path,
    config: &QueueNodeConfig,
) -> Result<(Arc<EntryLog>, GroupSnapshots), NodeError> {
    let group = directory.join("group");
    // As much in memory for the members behind as may wait for the disk, which
    // the node sets by its machine's memory (ADR-054).
    let window = ENTRY_WINDOW_BYTES.min(config.log.max_queued_bytes);
    let log =
        EntryLog::open_keeping(&group, config.log, window).map_err(|error| NodeError::Store {
            store: "the entry log",
            why: format!("{}: {error}", group.display()),
        })?;
    let snapshots = GroupSnapshots::open(&directory.join("group-snapshots")).map_err(|error| {
        NodeError::Store {
            store: "the group's snapshot files",
            why: error.to_string(),
        }
    })?;
    let snapshots = snapshots.with_unsynced(config.guard.unsynced());
    Ok((Arc::new(log), snapshots))
}

/// What keeps the member's log for its backup: all there is, until the backup
/// says what it needs.
pub(super) fn kept_for_backup(log: &EntryLog) -> Result<Arc<Keep>, NodeError> {
    let oldest = log.group_log().oldest_segment()?;
    let keep = Arc::new(Keep::from(oldest));
    let floor = Arc::clone(&keep);
    log.hold_back(Box::new(move |before| floor.removable(before)));
    Ok(keep)
}

/// What the group's member of `replica` is started with: its node is short as
/// `pressure` says, and what its shards, in `role`, proposed is in `backlog`
/// (ADR-060).
pub(super) fn member(
    replica: Replica,
    pressure: &Arc<Pressure>,
    (backlog, role): (Arc<Backlog>, Role),
) -> MemberConfig {
    // The log goes behind the member's snapshots, whoever takes them.
    let snapshots = replica.snapshot_every > 0;
    pressure.log().freed_by_snapshots(snapshots);
    MemberConfig {
        id: replica.id,
        peers: replica.peers,
        voter: replica.voter,
        listener: replica.listener,
        snapshot_every: replica.snapshot_every,
        keep_logs: replica.keep_logs,
        max_frame_bytes: replica.max_frame_bytes,
        election_timeout: ELECTION_TIMEOUT,
        reserves: Arc::new(pressure::Member::new(Arc::clone(pressure), backlog, role)),
    }
}
