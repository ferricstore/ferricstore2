//! The node's settings.

use std::path::Path;
use std::time::Duration;

use wf_application::commands::queue::SLOTS;
use wf_domain::retention::ResolvedRetention;
use wf_storage::log::GroupLogLimits;

use super::{Admission, NodeError};
use crate::supervision::pressure::Guard;

/// How long the schedule thread waits idle before polling, as Elixir's
/// scheduler sleeps between empty polls.
const SCHEDULE_POLL: Duration = Duration::from_secs(1);

/// Bytes of replaced value versions a running Flow keeps in memory by
/// default (ADR-016 phase D): a dozen or so typical payloads.
const KEPT_MEMORY_BYTES: u64 = 16 * 1024;
/// How long a value above 64 KiB stays in memory before it goes to disk:
/// a Flow done by then never writes it twice (ADR-029).
const VALUE_DISK_AFTER: Duration = Duration::from_secs(2);

/// Node settings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QueueNodeConfig {
    /// Shard threads, 1 through 1024.
    pub shards: u16,
    /// Group log limits; a record must hold the largest protocol body.
    pub log: GroupLogLimits,
    /// How long completed Flows are kept before removal (ADR-013).
    pub retention_ms: u64,
    /// Log segments between automatic snapshots; 0 takes none (ADR-013).
    pub snapshot_segments: u64,
    /// How long the schedule thread waits idle before firing due schedules
    /// at wall time; `None` fires them only on `FLOW.SCHEDULE.FIRE_DUE`
    /// (ADR-014 step 13).
    pub schedule_poll: Option<Duration>,
    /// Per-shard backlog limits for client requests (ADR-017).
    pub admission: Admission,
    /// Bytes of replaced value versions a running Flow keeps in memory;
    /// beyond them its versions go to disk (ADR-016 phase D).
    pub kept_memory_bytes: u64,
    /// How long a running Flow's value above 64 KiB stays in memory before
    /// it goes to disk (ADR-029).
    pub value_disk_after: Duration,
    /// Whether every change to the users writes `acl.conf` (Elixir's
    /// `FERRICSTORE_ACL_AUTO_SAVE`; ADR-030).
    pub acl_auto_save: bool,
    /// Whether the node is on hold (ADR-049): claims find nothing, a start
    /// that claims is refused, no schedule fires, no Flow times out and none
    /// is removed. Everything else works. Not for a group's member.
    pub held: bool,
    /// The memory and the disk space the node stays within (ADR-054).
    pub guard: Guard,
}

impl Default for QueueNodeConfig {
    fn default() -> Self {
        Self {
            shards: 16,
            log: GroupLogLimits {
                max_record_bytes: 32 * 1024 * 1024,
                ..GroupLogLimits::default()
            },
            retention_ms: ResolvedRetention::default().ttl_ms,
            snapshot_segments: 2,
            schedule_poll: Some(SCHEDULE_POLL),
            admission: Admission::default(),
            kept_memory_bytes: KEPT_MEMORY_BYTES,
            value_disk_after: VALUE_DISK_AFTER,
            acl_auto_save: false,
            held: false,
            guard: Guard::default(),
        }
    }
}

impl QueueNodeConfig {
    /// How often due schedules fire by themselves, if they do.
    pub(super) fn polls(&self) -> Option<Duration> {
        self.schedule_poll.filter(|_| !self.held)
    }

    /// Whether a node on its own with these settings opens `directory`.
    pub(super) fn opens_alone(&self, directory: &Path) -> Result<(), NodeError> {
        self.usable(directory)?;
        super::directory::alone(directory)?;
        if self.held {
            tracing::warn!("the node is on hold: it hands out no work until opened without --hold");
        }
        Ok(())
    }

    /// Whether a node with these settings opens `directory`.
    pub(super) fn usable(&self, directory: &Path) -> Result<(), NodeError> {
        if self.shards == 0 || self.shards > SLOTS {
            return Err(NodeError::InvalidShards);
        }
        // A restore into it did not finish (ADR-049).
        if wf_storage::backup::restoring(directory) {
            return Err(NodeError::Restoring);
        }
        Ok(())
    }
}
