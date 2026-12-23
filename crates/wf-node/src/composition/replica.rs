//! A replicated node (ADR-018): one member of a group whose log is the
//! entry log. The node starts with empty shards; the group applies every
//! committed round through [`Replicas`], so a restarted member rebuilds its
//! state from the log. The leader's shards decide rounds and propose them;
//! a follower's shards apply the leader's committed rounds and refuse client
//! requests as not led here. A follower takes snapshots of its shards'
//! portable images, and the leader keeps a follower's newer one, so every
//! member drops its log behind a snapshot; a member the leader's log no
//! longer reaches installs one, and a restarted member starts from its
//! newest.

mod machine;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use wf_application::commands::queue::{MemberRole, Reply, Route, ServiceError};
use wf_consensus::group::{ELECTION_TIMEOUT, Member, MemberConfig, Role as GroupRole};
use wf_ports::consensus::log::{ConsensusLog, SnapshotStore};
use wf_storage::log::EntryLog;
use wf_storage::snapshot::files::group::GroupSnapshots;

use crate::supervision;
use crate::supervision::shard::level::Active;
use crate::supervision::shard::role::Role;
use crate::supervision::shard::sink::Sink;

use super::{NodeError, QueueNode, QueueNodeConfig, Started, cold, credit, start_schedules};

/// This node's place in its group.
pub struct Replica {
    /// This member's id.
    pub id: u64,
    /// Every member's Raft address (`host:port`, resolved on each
    /// connection), this one's included.
    pub peers: BTreeMap<u64, String>,
    /// Whether this member joins its group as a voter; a replica takes
    /// every entry and answers reads but never votes (ADR-020).
    pub voter: bool,
    /// The bound listener for other members' Raft traffic.
    pub listener: std::net::TcpListener,
    /// Entries applied since the last snapshot at which a follower takes
    /// the next, and the leader keeps a follower's newer one; 0 takes none.
    pub snapshot_every: u64,
    /// Entries kept in the log behind a snapshot.
    pub keep_logs: u64,
    /// The largest frame between members (`wf_consensus::group::MAX_FRAME_BYTES`
    /// unless set otherwise; every member is given the same).
    pub max_frame_bytes: u32,
}

/// How long a stopping node waits for its group's work to stop.
const STOP_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// The group member and the runtime it runs on.
pub(crate) struct Group {
    pub(super) member: Option<Member>,
    runtime: Option<tokio::runtime::Runtime>,
    /// Why the first lost round was lost.
    lost: Arc<OnceLock<String>>,
    /// The node as the group's machine.
    machine: Arc<machine::Replicas>,
}

impl Group {
    fn leader(&self) -> Option<u64> {
        self.member.as_ref().and_then(Member::leader)
    }

    /// The group's leadership as this member knows it.
    pub(crate) fn route(&self) -> Option<Route> {
        self.member.as_ref().map(|member| Route {
            leader: member.leader(),
            term: member.term(),
        })
    }

    /// This member's role in its group as it knows it (ADR-020).
    pub(crate) fn role(&self) -> MemberRole {
        match self.member.as_ref().map(Member::role) {
            Some(GroupRole::Replica) => MemberRole::Replica,
            Some(GroupRole::Voter) | None => MemberRole::Voter,
        }
    }

    /// Gives member `member` `role`, asking the leader when this member
    /// does not lead; `reply` once the change is committed (ADR-020).
    pub(crate) fn change_role(&self, member: u64, role: MemberRole, reply: Reply<()>) {
        let Some(own) = self.member.as_ref() else {
            return reply(Err(ServiceError::Unavailable));
        };
        let role = match role {
            MemberRole::Voter => GroupRole::Voter,
            MemberRole::Replica => GroupRole::Replica,
        };
        own.change(
            (member, role),
            Box::new(move |outcome| reply(outcome.map_err(ServiceError::rejected))),
        );
    }

    /// Stops the member, then its runtime, waiting up to [`STOP_WAIT`] for
    /// work still running there. The member closes its log and snapshot
    /// store first, so work still waiting on the disk (a vote, a snapshot
    /// being saved) changes nothing more: a stopped node writes nothing
    /// more to its directory.
    ///
    /// On a thread of another runtime (the binary drops its node on one), a
    /// runtime may not be waited for: it then ends in the background, its
    /// member's log and store already closed.
    pub(crate) fn stop(&mut self) {
        if let Some(member) = self.member.take() {
            member.shutdown();
        }
        if let Some(runtime) = self.runtime.take() {
            if tokio::runtime::Handle::try_current().is_ok() {
                runtime.shutdown_background();
            } else {
                runtime.shutdown_timeout(STOP_WAIT);
            }
        }
    }
}

impl QueueNode {
    /// Opens member `replica.id` of a replicated group in `directory`.
    ///
    /// # Errors
    /// Refuses an invalid shard count, cold files or an entry log that do
    /// not open, and a member or thread that does not start.
    pub fn open_replicated(
        directory: &Path,
        config: QueueNodeConfig,
        replica: Replica,
    ) -> Result<Self, NodeError> {
        if config.held {
            return Err(NodeError::Group(
                "a group's member cannot be opened on hold",
            ));
        }
        config.usable(directory)?;
        // Every committed round is applied again, so no earlier cold file
        // is named.
        let (cold, mut states) = cold::shards(directory, &config)?;
        cold::tidy(&cold, &mut states, &std::collections::HashSet::new())?;
        // Snapshots write each finished Flow to a part once (ADR-022).
        for state in &mut states {
            state.list_stubs();
        }
        let group = directory.join("group");
        let log = EntryLog::open(&group, config.log).map_err(|error| NodeError::Store {
            store: "the entry log",
            why: format!("{}: {error}", group.display()),
        })?;
        let proposer = Arc::new(OnceLock::new());
        let poisoned = Arc::new(AtomicBool::new(false));
        let lost = Arc::new(OnceLock::new());
        let role = Role::follower();
        let (completions, committed_seqs, completers) =
            supervision::completer::start_group(config.shards, &poisoned, &lost)
                .ok_or(NodeError::Thread)?;
        let sink = Sink::Group {
            proposer: Arc::clone(&proposer),
            poisoned,
            completions,
            committed_seqs,
        };
        let started = Started::new(
            states,
            (&config, directory),
            sink,
            (role.clone(), Active::grouped()),
        )?;
        let machine = Arc::new(machine::Replicas {
            router: Arc::downgrade(&started.router),
            role,
        });
        let replicas = Arc::clone(&machine);
        // Named for its member, so an event says which member emitted it.
        let runtime =
            supervision::runtime(&format!("wf-group-{}", replica.id)).ok_or(NodeError::Thread)?;
        let member = MemberConfig {
            id: replica.id,
            peers: replica.peers,
            voter: replica.voter,
            listener: replica.listener,
            snapshot_every: replica.snapshot_every,
            keep_logs: replica.keep_logs,
            max_frame_bytes: replica.max_frame_bytes,
            election_timeout: ELECTION_TIMEOUT,
        };
        let snapshots =
            GroupSnapshots::open(&directory.join("group-snapshots")).map_err(|error| {
                NodeError::Store {
                    store: "the group's snapshot files",
                    why: error.to_string(),
                }
            })?;
        let gauge = log.gauge();
        let stores = (
            Arc::new(log) as Arc<dyn ConsensusLog>,
            Arc::new(snapshots) as Arc<dyn SnapshotStore>,
        );
        let (member, _proposing) =
            Member::start_with_proposer(runtime.handle(), member, stores, machine, &proposer)
                .map_err(NodeError::Member)?;
        let _set = started.router.reader.set(member.reader());
        let (schedule_jobs, scheduling) = start_schedules(&started.router, config.schedule_poll)?;
        Ok(Self {
            credit_cache: credit::Cache::default(),
            router: Some(started.router),
            waiters: started.waiters,
            shards: started.shards,
            completers,
            waiter: Some(started.waiter),
            snapshots: None,
            snapshot_stop: None,
            snapshotter: None,
            backup: None,
            schedule_jobs: Some(schedule_jobs),
            scheduling: Some(scheduling),
            group: Some(Group {
                member: Some(member),
                runtime: Some(runtime),
                lost,
                machine: replicas,
            }),
            measured: super::measures::Measured::new(directory, gauge),
        })
    }

    /// Hands leadership on before the node stops (ADR-034): its shards
    /// decide no more client requests, which go to the leader instead, and
    /// as its group's leader it hands leadership to the most up-to-date
    /// voter once every round it decided is committed. The member that
    /// leads then, once one other than this node does within `wait`;
    /// `None` for a node that is not replicated. Blocks until then.
    #[must_use]
    pub fn hand_over(&self, wait: std::time::Duration) -> Option<u64> {
        let group = self.group.as_ref()?;
        group.machine.stop_serving();
        group.member.as_ref()?.hand_over(wait)
    }

    /// The member that leads this node's group, as this member knows it;
    /// `None` for a node that is not replicated.
    #[must_use]
    pub fn leader(&self) -> Option<u64> {
        self.group.as_ref().and_then(Group::leader)
    }

    /// Whether the node is ready for clients (ADR-019): not stopped by a
    /// lost round, its log taking writes, and, in a group, with its Raft
    /// core running (ADR-046) and knowing its leader (a follower then
    /// reroutes clients there).
    #[must_use]
    pub fn ready(&self) -> bool {
        !self.poisoned()
            && !self.measured.log.failed()
            && self.failed().is_none()
            && (self.group.is_none() || self.leader().is_some())
    }

    /// Whether a lost round stopped this node: it serves nothing more and
    /// must be reopened (ADR-018).
    #[must_use]
    pub fn poisoned(&self) -> bool {
        self.router
            .as_ref()
            .is_some_and(|router| router.poisoned.load(Ordering::Acquire))
    }

    /// Why the round that stopped this node was lost, once one was.
    #[must_use]
    pub fn lost(&self) -> Option<String> {
        self.group
            .as_ref()
            .and_then(|group| group.lost.get().cloned())
    }

    /// Why this node's member stopped taking part in its group, once its
    /// Raft core stopped by itself (ADR-046): the node must be started
    /// again. `None` for a node that is not replicated or whose core runs.
    #[must_use]
    pub fn failed(&self) -> Option<String> {
        self.group.as_ref()?.member.as_ref()?.failed()
    }
}
