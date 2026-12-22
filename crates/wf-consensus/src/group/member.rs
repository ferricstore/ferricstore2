//! One member of a replicated group (ADR-018), on the node's Tokio runtime:
//! its Raft over the consensus log, the peer listener, the proposer and a
//! watcher that demotes the machine when this member stops leading, and
//! the snapshots that let it drop its log behind them. A
//! member whose log lacks the mark that it votes asks the others what they
//! hold before it votes, and a fresh group is formed by its lowest-numbered
//! voter once every other member reports an empty log (`join`); its leader
//! adds the replicas (`roles`, ADR-020). A leader told to stop hands
//! leadership on first (ADR-034).

mod fetch;
mod levels;
mod snapshots;
mod watch;

pub use levels::Levels;

/// How long [`Member::shutdown`] waits for its Raft to stop.
const STOP_WAIT: Duration = Duration::from_secs(10);
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::{Raft, SnapshotPolicy};
use tokio::runtime::Handle;
use tokio::task::JoinHandle;
use wf_ports::consensus::log::{ConsensusLog, ReplicatedMachine, SnapshotStore};

use super::join::serve_member_with;
use super::machine::Bridge;
use super::proposer::{self, Proposer};
use super::reads::{self, Asking, ReadIndexCoalescer, Reader};
use super::roles::{self, Role};
use super::transport::{Listening, Tcp, Transport};
use super::wire::{self, Recipient};
use super::{Config, LogStore, Peers};

/// How a member reaches the others: over TCP from the bound listener a
/// node gives, or over the transport another listener readies (ADR-041).
pub struct MemberConfig<L = std::net::TcpListener> {
    /// This member's id.
    pub id: u64,
    /// Every member's Raft address (`host:port`, resolved on each
    /// connection), this one's included.
    pub peers: BTreeMap<u64, String>,
    /// Whether this member joins its group as a voter; a replica joins as a
    /// learner, which applies every entry but never votes (ADR-020).
    pub voter: bool,
    /// The bound listener for other members' Raft traffic.
    pub listener: L,
    /// Entries applied since the last snapshot at which a follower takes
    /// the next, and a leader keeps a follower's newer one (phase 3); 0
    /// takes none.
    pub snapshot_every: u64,
    /// Entries kept in the log behind a snapshot, so a slightly late member
    /// catches up from the log instead of a snapshot.
    pub keep_logs: u64,
    /// The largest frame this member sends or accepts from the others
    /// ([`super::MAX_FRAME_BYTES`] unless set otherwise; every member is
    /// given the same). An entry must fit one.
    pub max_frame_bytes: u32,
    /// The milliseconds a follower waits to hear a leader before it
    /// stands, drawn anew from this range each time it waits
    /// ([`ELECTION_TIMEOUT`] in a node). A simulation gives each member a
    /// range one millisecond wide, so the draw is fixed (ADR-041).
    pub election_timeout: Range<u64>,
}

/// The range a node's members draw their election timeouts from, in
/// milliseconds.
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

/// The most entries a leader sends a member in one request; the log store
/// ends a request's read at its byte budget first when rounds are large
/// (`LogStore`). `OpenRaft`'s default, 300, held a group's commits to 300
/// entries a round trip to a member (ADR-018, 3 Dec).
const PAYLOAD_ENTRIES: u64 = 4_096;

/// The group's `OpenRaft` settings, keeping `keep_logs` entries behind a
/// snapshot and drawing election timeouts from `election_timeout`.
fn raft_config(
    keep_logs: u64,
    election_timeout: Range<u64>,
) -> Result<openraft::Config, MemberError> {
    openraft::Config {
        heartbeat_interval: 100,
        // Replication replies prove liveness and renew the leader lease; skip
        // redundant heartbeat RPCs under sustained writes (100 + 100 < 500).
        heartbeat_min_interval: Some(100),
        election_timeout_min: election_timeout.start,
        election_timeout_max: election_timeout.end,
        // Followers take snapshots themselves (`snapshots`).
        snapshot_policy: SnapshotPolicy::Never,
        max_in_snapshot_log_to_keep: keep_logs,
        // A member that lost its data comes back with an empty log; the
        // leader then starts its progress for it over instead of
        // stopping. OpenRaft warns that such a member may vote unsafely:
        // `ballot` keeps it from voting until it caught up, and the
        // leader never lowers its commit point (ADR-019).
        allow_log_reversion: Some(true),
        // A member that heard no leader asks the others before it stands,
        // so one cut off from a leader they still hear does not come back
        // in a higher term and unseat it (ADR-018).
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

/// A running member; [`Member::shutdown`] stops it. It reaches the others
/// over TCP unless it started over another transport (ADR-041).
pub struct Member<T = Tcp> {
    id: u64,
    transport: T,
    raft: Raft<Config, Bridge>,
    runtime: Handle,
    tasks: Vec<JoinHandle<()>>,
    /// Lets reads on this member wait until it is current.
    reader: Reader,
    /// Every member's Raft address, the frame limit, and whether this
    /// member joins as a voter (ADR-020).
    group: (BTreeMap<u64, String>, u32, bool),
    /// Closed first as the member stops.
    stores: (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>),
    /// Set once the member is told to stop: as a leader, it hands
    /// leadership on (ADR-034).
    stepping: Arc<AtomicBool>,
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
        runtime.block_on(Self::starting(config, stores, machine, epoch()))
    }

    /// [`Member::start`] as a future, awaited on the runtime the member
    /// runs on, with `epoch` as its process epoch: it must differ from
    /// every earlier start's, as a simulation's do (ADR-041).
    ///
    /// # Errors
    /// As [`Member::start`].
    pub async fn starting<L>(
        config: MemberConfig<L>,
        (log, store): (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>),
        machine: Arc<dyn ReplicatedMachine>,
        epoch: u64,
    ) -> Result<(Self, Proposer), MemberError>
    where
        L: Listening<Transport = T>,
    {
        let MemberConfig {
            id,
            peers,
            voter,
            listener,
            snapshot_every,
            keep_logs,
            max_frame_bytes,
            election_timeout,
        } = config;
        let raft_config = raft_config(keep_logs, election_timeout)?;
        let (transport, listener) = listener.ready().map_err(|error| failed(&error))?;
        let closing = (Arc::clone(&log), Arc::clone(&store));
        let bridge = Bridge::new(Arc::clone(&machine), (id, epoch), Arc::clone(&store));
        bridge.restore().await.map_err(|error| failed(&error))?;
        let raft = Raft::new(
            id,
            Arc::new(raft_config),
            Peers::over(transport.clone(), peers.clone(), max_frame_bytes),
            LogStore::for_member(Arc::clone(&log), id, bridge.epoch()),
            bridge.clone(),
        )
        .await
        .map_err(|error| failed(&error))?;
        // Set once, before any entry can be applied with a leader to check.
        let _set = bridge.metrics.set(raft.metrics());
        let (proposer, proposing) = proposer::start(raft.clone(), bridge.epoch(), bridge.handed());
        let read_index = ReadIndexCoalescer::for_raft(raft.clone());
        let (reader, reading) = reads::start(Asking {
            raft: raft.clone(),
            read_index: read_index.clone(),
            peers: peers.clone(),
            own: id,
            limit: max_frame_bytes,
            transport: transport.clone(),
        });
        let own = Recipient {
            group: wire::group_id(&peers),
            member: id,
        };
        let listed = peers.keys().copied().collect();
        let group = (peers.clone(), max_frame_bytes, voter);
        let stepping = Arc::new(AtomicBool::new(false));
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
                read_index,
            )),
            runtime.spawn(proposing),
            runtime.spawn(reading),
            runtime.spawn(watch::watch(raft.metrics(), id, machine)),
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
            },
            proposer,
        ))
    }

    /// The member that leads, as this member knows it.
    #[must_use]
    pub fn leader(&self) -> Option<u64> {
        self.raft.metrics().borrow_watched().current_leader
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

    /// This member's role in its group's membership as it knows it, or the
    /// role it joins with before it is in it (ADR-020).
    #[must_use]
    pub fn role(&self) -> Role {
        let joins = if self.group.2 {
            Role::Voter
        } else {
            Role::Replica
        };
        roles::held(&self.raft.metrics().borrow_watched(), self.id).unwrap_or(joins)
    }

    /// The voter sets of its group's membership as this member knows it:
    /// one, or two in a joint configuration.
    #[must_use]
    pub fn voters(&self) -> Vec<BTreeSet<u64>> {
        let metrics = self.raft.metrics();
        let seen = metrics.borrow_watched();
        seen.membership_config
            .membership()
            .get_joint_config()
            .clone()
    }

    /// Gives member `member` `role`, asking the leader when this member
    /// does not lead; `done` once the change is committed, or with the
    /// refusal's reply text.
    pub fn change(&self, (member, role): (u64, Role), done: Changed) {
        let (peers, limit, _) = &self.group;
        if !peers.contains_key(&member) {
            return done(Err(format!("ERR member {member} is not in this group")));
        }
        let raft = self.raft.clone();
        let (own, peers, limit) = (self.id, peers.clone(), *limit);
        let transport = self.transport.clone();
        self.runtime.spawn(async move {
            let asker = (own, &peers, limit, &transport);
            done(roles::asked(&raft, asker, (member, role)).await);
        });
    }

    /// Tells the member it stops (ADR-034): as a leader, once every entry
    /// it appended is committed, it hands leadership to the most
    /// up-to-date voter. The member that leads then, once one other than
    /// this one does within `wait`; blocks until then, so it is called
    /// from a thread no runtime polls tasks on (Tokio's `Handle::block_on`
    /// panics on one). The node stops taking writes before it calls this,
    /// so no round is refused.
    #[must_use]
    pub fn hand_over(&self, wait: Duration) -> Option<u64> {
        self.runtime.block_on(self.handing_over(wait))
    }

    /// [`Member::hand_over`] as a future, awaited on the runtime the member
    /// runs on, whose clock `wait` is measured by (ADR-041).
    pub async fn handing_over(&self, wait: Duration) -> Option<u64> {
        self.stepping.store(true, Ordering::Release);
        roles::handed(&self.raft, self.id, wait).await
    }

    /// Stops the member: its Raft, listener, proposer and watcher. Its log
    /// and snapshot store close first, so work still running there (a vote
    /// or a capture waiting on its disk) changes nothing more: a change
    /// still waiting on the log is refused at once, which also frees the
    /// runtime thread it holds.
    ///
    /// Its Raft stops on its own runtime, waited for here up to
    /// ten seconds without blocking on that runtime, so it may be called
    /// from a thread of another runtime (the binary drops its node on one).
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
