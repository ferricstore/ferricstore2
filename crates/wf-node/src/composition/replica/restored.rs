//! A lone node's data directory made of a member's backup (ADR-052): a node
//! on hold installs the member's snapshot and applies the entries after it,
//! as a follower does, and its own snapshot is what the directory starts from.

use std::sync::{Arc, mpsc};

use wf_consensus::group::{committed, skip_head};
use wf_ports::consensus::log::{
    Applied, CommittedProposal, ConsensusLogError, ReplicatedMachine, SnapshotStore,
};
use wf_storage::backup::{Backup, BackupError, Moment, Restoring};
use wf_storage::snapshot::files::group::GroupSnapshots;

use crate::composition::{QueueNode, QueueNodeConfig};
use crate::supervision::shard::role::Role;

use super::machine::Replicas;

/// Bytes of rounds applied at once.
const BATCH_BYTES: usize = 4 * 1024 * 1024;
/// Rounds applied at once.
const BATCH: usize = 1_024;

fn unmade(what: &str, error: &dyn std::fmt::Display) -> BackupError {
    BackupError::Refused(format!("{what}: {error}"))
}

/// Waits for the machine's answer to `call`.
fn answered(call: impl FnOnce(Applied)) -> Result<(), ConsensusLogError> {
    let (told, answer) = mpsc::channel();
    call(Box::new(move |outcome| {
        // Nobody waits only when the node stopped.
        let _told = told.send(outcome);
    }));
    answer
        .recv()
        .unwrap_or_else(|_| Err(ConsensusLogError::new("the node stopped".to_owned())))
}

/// The rounds of the entries read, applied a batch at a time.
struct Rounds<'a> {
    machine: &'a Replicas,
    waiting: Vec<CommittedProposal>,
    bytes: usize,
}

impl Rounds<'_> {
    fn take(&mut self, entry: &[u8]) -> Result<(), BackupError> {
        let round = committed(entry)
            .map_err(|error| BackupError::Damaged(format!("an entry of the log: {error}")))?;
        if let Some(round) = round {
            self.bytes = self.bytes.saturating_add(entry.len());
            self.waiting.push(round);
        }
        if self.bytes >= BATCH_BYTES || self.waiting.len() >= BATCH {
            self.apply()?;
        }
        Ok(())
    }

    fn apply(&mut self) -> Result<(), BackupError> {
        self.bytes = 0;
        let rounds = std::mem::take(&mut self.waiting);
        if rounds.is_empty() {
            return Ok(());
        }
        answered(|done| self.machine.apply(rounds, done))
            .map_err(|error| unmade("the entries of the log do not apply", &error))
    }
}

/// Makes the directory that `restoring` holds, into which `backup` restored
/// `moment` of a group's member, a lone node's.
///
/// # Errors
/// What the backup's files hold that this release does not read, damage, and
/// a node that does not start in the directory.
pub(crate) fn settle(
    restoring: Restoring,
    (backup, moment): (&Backup, &Moment),
) -> Result<(), BackupError> {
    let config = QueueNodeConfig {
        shards: moment.base.shards,
        snapshot_segments: 0,
        schedule_poll: None,
        held: true,
        ..QueueNodeConfig::default()
    };
    let not_opened = |error| unmade("a node does not open where the backup is restored", &error);
    let node = QueueNode::opened(restoring.data(), config, (None, None)).map_err(not_opened)?;
    let Some(router) = node.router.as_ref() else {
        return Err(BackupError::Stopped);
    };
    let machine = Replicas {
        router: Arc::downgrade(router),
        role: Role::follower(),
    };
    let unread = |error| unmade("the member's snapshot does not install", &error);
    let snapshots = GroupSnapshots::open(&restoring.data().join("group-snapshots"))
        .map_err(|error| unmade("the member's snapshot does not open", &error))?;
    if let Some(newest) = snapshots.adopted()? {
        let mut snapshot = snapshots.open(newest).map_err(unread)?;
        skip_head(&mut snapshot)
            .map_err(|error| unmade("the member's snapshot does not install", &error))?;
        answered(|done| machine.install(snapshot, done)).map_err(unread)?;
    }
    let mut rounds = Rounds {
        machine: &machine,
        waiting: Vec::new(),
        bytes: 0,
    };
    backup.entries(moment, config.log, &mut |entry| rounds.take(entry))?;
    rounds.apply()?;
    node.snapshot().map_err(not_opened)?;
    drop(node);
    restoring.finish()
}
