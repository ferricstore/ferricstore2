//! One member of a replicated group (ADR-018, ADR-020, ADR-034) running on
//! the node's Tokio runtime: Raft over the consensus log, peer server,
//! proposer, leadership watcher, and snapshot coordination.

mod fetch;
mod levels;
mod membership;
mod snapshots;
mod status;
#[cfg(test)]
mod tests;
mod watch;

pub use levels::Levels;
pub use status::{Other, Status};

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::{Raft, SnapshotPolicy};
use tokio::runtime::Handle;
use tokio::task::JoinHandle;
use wf_ports::consensus::log::{ConsensusLog, ReplicatedMachine, SnapshotStore};

use super::ballot::Ballot;
use super::join::serve_member_with;
use super::machine::Bridge;
use super::proposer::{self, Proposer};
use super::reads::{self, Asking, ReadIndexCoalescer, Reader};
use super::roles;
use super::transport::{Listening, Tcp, Transport};
use super::wire::{self, Recipient};
use super::{Config, LogStore, Peers};

/// How long [`Member::shutdown`] waits for its Raft to stop.
const STOP_WAIT: Duration = Duration::from_secs(10);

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
    /// Largest peer frame size (default [`super::MAX_FRAME_BYTES`]).
    pub max_frame_bytes: u32,
    /// Election timeout draw range in milliseconds ([`ELECTION_TIMEOUT`]).
    pub election_timeout: Range<u64>,
}

/// Election timeout draw range for production nodes, in milliseconds.
pub const ELECTION_TIMEOUT: Range<u64> = 500..1_000;

/// A member that could not start.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberError(String);

impl fmt::Display for MemberError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "group member: {}", self.0)
    }
}

impl std::error::Error for MemberError {}

fn failed(error: &impl fmt::Display) -> MemberError {
    MemberError(error.to_string())
}

/// Max entries per append RPC; the log store bounds bytes first (ADR-018).
const PAYLOAD_ENTRIES: u64 = 4_096;

/// The group's `OpenRaft` settings, keeping `keep_logs` entries behind a
/// snapshot and drawing election timeouts from `election_timeout`.
fn raft_config(
    keep_logs: u64,
    election_timeout: Range<u64>,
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
        // Avoid disruptive elections from partitioned followers (ADR-018).
        enable_pre_vote: Some(true),
        max_payload_entries: PAYLOAD_ENTRIES,
        ..openraft::Config::default()
    }
    .validate()
    .map_err(|error| failed(&error))
}

/// Called once with a role change's outcome: the refusal's reply text when
/// it was refused.
pub type Changed = Box<dyn FnOnce(Result<(), String>) + Send>;

/// A running member; [`Member::shutdown`] stops it (ADR-041).
pub struct Member<T = Tcp> {
    id: u64,
    transport: T,
    raft: Raft<Config, Bridge>,
    runtime: Handle,
    tasks: Vec<JoinHandle<()>>,
    reader: Reader,
    group: (BTreeMap<u64, String>, u32, bool),
    stores: (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>),
    stepping: Arc<AtomicBool>,
    formed: Arc<OnceLock<bool>>,
    levels_flight: levels::Flight,
}

/// A process's epoch: the wall clock in nanoseconds when it starts, so a
/// restarted process never takes an earlier one's.
fn epoch() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(1, |elapsed| {
            u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX)
        })
}

impl<T: Transport> Member<T> {
    /// Starts the member on `runtime` over `log`, applying to `machine`;
    /// returns it with its proposer. Its process epoch is the wall clock's.
    ///
    /// # Errors
    /// Refuses a listener that cannot join the runtime and a Raft that does
    /// not start.
    pub fn start<L>(
        runtime: &Handle,
        config: MemberConfig<L>,
        stores: (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>),
        machine: Arc<dyn ReplicatedMachine>,
    ) -> Result<(Self, Proposer), MemberError>
    where
        L: Listening<Transport = T>,
    {
        runtime.block_on(Self::starting_into(config, stores, machine, epoch(), None))
    }

    /// Like [`Self::start`], populating `proposer_slot` before any Raft entry
    /// can promote `machine` so shard sinks never observe an empty slot.
    ///
    /// # Errors
    /// As [`Self::start`].
    pub fn start_with_proposer<L>(
        runtime: &Handle,
        config: MemberConfig<L>,
        stores: (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>),
        machine: Arc<dyn ReplicatedMachine>,
        proposer_slot: &OnceLock<Proposer>,
    ) -> Result<(Self, Proposer), MemberError>
    where
        L: Listening<Transport = T>,
    {
        runtime.block_on(Self::starting_into(
            config,
            stores,
            machine,
            epoch(),
            Some(proposer_slot),
        ))
    }

    /// [`Member::start`] as a future, awaited on the runtime the member
    /// runs on, with `epoch` as its process epoch (ADR-041).
    ///
    /// # Errors
    /// As [`Member::start`].
    pub async fn starting<L>(
        config: MemberConfig<L>,
        stores: (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>),
        machine: Arc<dyn ReplicatedMachine>,
        epoch: u64,
    ) -> Result<(Self, Proposer), MemberError>
    where
        L: Listening<Transport = T>,
    {
        Self::starting_into(config, stores, machine, epoch, None).await
    }

    async fn start_raft(
        id: u64,
        raft_cfg: openraft::Config,
        (transport, peers, max_frame_bytes): (T, BTreeMap<u64, String>, u32),
        (log, store): (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>),
        machine: Arc<dyn ReplicatedMachine>,
        epoch: u64,
    ) -> Result<(Bridge, Raft<Config, Bridge>), MemberError> {
        let bridge = Bridge::new(machine, (id, epoch), Arc::clone(&store));
        bridge.restore().await.map_err(|error| failed(&error))?;
        let raft = Raft::new(
            id,
            Arc::new(raft_cfg),
            Peers::over(transport, peers, max_frame_bytes),
            LogStore::for_member(log, id, bridge.epoch(), store.blocks()),
            bridge.clone(),
        )
        .await
        .map_err(|error| failed(&error))?;
        Ok((bridge, raft))
    }

    async fn starting_into<L>(
        config: MemberConfig<L>,
        (log, store): (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>),
        machine: Arc<dyn ReplicatedMachine>,
        epoch: u64,
        proposer_slot: Option<&OnceLock<Proposer>>,
    ) -> Result<(Self, Proposer), MemberError>
    where
        L: Listening<Transport = T>,
    {
        let raft_cfg = raft_config(config.keep_logs, config.election_timeout)?;
        let (transport, listener) = config.listener.ready().map_err(|error| failed(&error))?;
        let (id, peers, voter) = (config.id, config.peers, config.voter);
        let (max_frame_bytes, snapshot_every) = (config.max_frame_bytes, config.snapshot_every);
        let closing = (Arc::clone(&log), Arc::clone(&store));
        let (bridge, raft) = Self::start_raft(
            id,
            raft_cfg,
            (transport.clone(), peers.clone(), max_frame_bytes),
            (Arc::clone(&log), Arc::clone(&store)),
            Arc::clone(&machine),
            epoch,
        )
        .await?;
        let leader_term = bridge.leader_term();
        let (proposer, proposing) = proposer::start(
            raft.clone(),
            id,
            bridge.epoch(),
            bridge.handed(),
            Arc::clone(&leader_term),
        );
        if let Some(slot) = proposer_slot {
            let _set = slot.set(proposer.clone());
        }
        // Set after `proposer_slot` is populated and before any promotion runs.
        let _set = bridge.metrics.set(raft.metrics());
        let read_index = ReadIndexCoalescer::for_raft(raft.clone());
        let (reader, reading) = reads::start(Asking {
            raft: raft.clone(),
            read_index: read_index.clone(),
            peers: peers.clone(),
            own: id,
            limit: max_frame_bytes,
            transport: transport.clone(),
        });
        let ballot = Arc::new(Ballot::new(!log.voter()));
        if let Some(position) = bridge.position().0 {
            ballot.starts(position);
        }
        let own = Recipient {
            group: wire::group_id(&peers),
            member: id,
        };
        let listed = peers.keys().copied().collect();
        let group = (peers.clone(), max_frame_bytes, voter);
        let stepping = Arc::new(AtomicBool::new(false));
        let formed = Arc::new(OnceLock::new());
        let runtime = Handle::current();
        let tasks = vec![
            runtime.spawn(roles::keep(
                raft.clone(),
                listed,
                (id, Arc::clone(&stepping)),
            )),
            runtime.spawn(snapshots::snapshots(
                (raft.clone(), bridge),
                (peers.clone(), own, max_frame_bytes),
                (snapshot_every, transport.clone()),
            )),
            runtime.spawn(serve_member_with(
                (transport.clone(), listener),
                raft.clone(),
                (peers, id, voter),
                (log, store, max_frame_bytes),
                (read_index, Arc::clone(&formed), ballot),
            )),
            runtime.spawn(proposing),
            runtime.spawn(reading),
            runtime.spawn(watch::watch(
                raft.server_metrics(),
                id,
                machine,
                leader_term,
            )),
        ];
        Ok((
            Self {
                id,
                transport,
                raft,
                runtime,
                tasks,
                reader,
                group,
                stores: closing,
                stepping,
                formed,
                levels_flight: Arc::default(),
            },
            proposer,
        ))
    }

    /// The member that leads, as this member knows it.
    #[must_use]
    pub fn leader(&self) -> Option<u64> {
        self.raft.metrics().borrow_watched().current_leader
    }

    /// Reads the leading member from this member's metrics, returning `None`
    /// when no leader is known or when this member itself is still recorded
    /// (for example right after stepping down).
    pub fn other_leader(&self) -> Box<dyn Fn() -> Option<u64> + Send + Sync> {
        let (own, metrics) = (self.id, self.raft.metrics());
        Box::new(move || {
            metrics
                .borrow_watched()
                .current_leader
                .filter(|&leader| leader != own)
        })
    }

    /// The Raft term this member knows: it changes whenever leadership does.
    #[must_use]
    pub fn term(&self) -> u64 {
        self.raft.metrics().borrow_watched().current_term
    }

    /// Lets a read on this member wait until the member applied everything
    /// the leader had committed when the read arrived.
    #[must_use]
    pub fn reader(&self) -> Reader {
        self.reader.clone()
    }

    /// Whether this member leads and its Raft core is still running.
    #[must_use]
    pub fn leads(&self) -> bool {
        let metrics = self.raft.metrics();
        let seen = metrics.borrow_watched();
        seen.running_state.is_ok() && seen.current_leader == Some(self.id)
    }

    /// Hands leadership to the most up-to-date voter once committed entries
    /// settle, blocking up to `wait` (ADR-034); call outside the Tokio runtime.
    #[must_use]
    pub fn hand_over(&self, wait: Duration) -> Option<u64> {
        self.runtime.block_on(self.handing_over(wait))
    }

    /// [`Member::hand_over`] as a future on the member's runtime (ADR-041).
    pub async fn handing_over(&self, wait: Duration) -> Option<u64> {
        self.stepping.store(true, Ordering::Release);
        roles::handed(&self.raft, self.id, wait).await
    }

    /// Closes log and snapshot stores first, stops Raft (waiting up to
    /// `STOP_WAIT` without blocking this thread on the member runtime), and
    /// aborts background tasks.
    pub fn shutdown(self) {
        let (log, store) = &self.stores;
        log.close();
        store.close();
        let (stopped, waiting) = std::sync::mpsc::channel();
        let raft = self.raft.clone();
        drop(self.runtime.spawn(async move {
            // A failed shutdown leaves nothing to clean up.
            let _stopped = raft.shutdown().await;
            let _told = stopped.send(());
        }));
        // A Raft that does not stop in time is left to its runtime's end.
        let _waited = waiting.recv_timeout(STOP_WAIT);
        for task in self.tasks {
            task.abort();
        }
    }
}
