//! What a member is started with, and its `OpenRaft` settings.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use openraft::SnapshotPolicy;
use wf_ports::consensus::reserves::Reserves;

use super::{MemberError, failed};

/// How a member reaches the others: over TCP or another transport (ADR-041).
pub struct MemberConfig<L = std::net::TcpListener> {
    /// This member's id.
    pub id: u64,
    /// Every member's Raft address (`host:port`), this one's included.
    pub peers: BTreeMap<u64, String>,
    /// Whether this member joins as a voter (`false` joins as a learner, ADR-020).
    pub voter: bool,
    /// The bound listener for other members' Raft traffic.
    pub listener: L,
    /// Entries applied between snapshots (`0` disables periodic snapshots).
    pub snapshot_every: u64,
    /// Entries kept in the log behind a snapshot.
    pub keep_logs: u64,
    /// Largest peer frame size (default [`super::super::MAX_FRAME_BYTES`]).
    pub max_frame_bytes: u32,
    /// Election timeout draw range in milliseconds ([`ELECTION_TIMEOUT`]).
    pub election_timeout: Range<u64>,
    /// What this member's node has left of its memory and disk (ADR-060).
    pub reserves: Arc<dyn Reserves>,
}

/// Election timeout draw range for production nodes, in milliseconds.
pub const ELECTION_TIMEOUT: Range<u64> = 500..1_000;

/// Max entries per append RPC; the log store bounds bytes first (ADR-018).
const PAYLOAD_ENTRIES: u64 = 4_096;

/// The group's `OpenRaft` settings, keeping `keep_logs` entries behind a
/// snapshot and drawing election timeouts from `election_timeout`. The member
/// stands for election once those run out if it `votes`; one that may have
/// lost its data does once it caught up (ADR-061).
pub(super) fn raft_config(
    keep_logs: u64,
    election_timeout: Range<u64>,
    votes: bool,
) -> Result<openraft::Config, MemberError> {
    openraft::Config {
        heartbeat_interval: 100,
        // Skip redundant heartbeats while replication replies renew the lease.
        heartbeat_min_interval: Some(100),
        election_timeout_min: election_timeout.start,
        election_timeout_max: election_timeout.end,
        snapshot_policy: SnapshotPolicy::Never,
        max_in_snapshot_log_to_keep: keep_logs,
        // `ballot` blocks voting until caught up after data loss (ADR-019).
        allow_log_reversion: Some(true),
        enable_elect: votes,
        // Avoid disruptive elections from partitioned followers (ADR-018).
        enable_pre_vote: Some(true),
        max_payload_entries: PAYLOAD_ENTRIES,
        ..openraft::Config::default()
    }
    .validate()
    .map_err(|error| failed(&error))
}
