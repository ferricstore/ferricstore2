//! The state machine bridge (ADR-018): `OpenRaft` applies committed entries
//! here, and the node's machine (the `ReplicatedMachine` port) sees what it
//! must change.
//!
//! A proposal carries the epoch of the process that proposed it; a leader's
//! shards applied its own rounds when they decided them, so entries this
//! member proposed with this process's epoch only advance the applied
//! position (members started at once can share an epoch, so the entry's
//! leader must be this member too). Other proposals go to the machine in
//! commit order. The blank entry a new leader commits
//! promotes the machine once it is this member's, in the term it leads, so
//! every earlier entry was applied first. A follower's machine is captured
//! for snapshots (phase 3); a leader's is not, since its shards hold rounds
//! not yet committed: a leader keeps a follower's snapshot it was offered
//! instead, so it can drop its log behind it. A demoted leader's shards may
//! still hold such rounds, so its machine is captured only once it applied
//! an entry for every round its proposer was handed, and a capture during
//! which another round was handed is dropped (ADR-041).

mod contiguity;
mod snapshots;
#[cfg(test)]
mod tests;

use std::future::{Future, ready};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use futures_util::TryStreamExt;
use futures_util::stream::Stream;
use openraft::storage::{EntryResponder, RaftStateMachine};
use openraft::type_config::alias::{
    EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, WatchReceiverOf,
};

use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::{EntryPayload, OptionalSend, RaftMetrics, Snapshot, SnapshotMeta, StoredMembership};
use tokio::sync::oneshot;
use wf_ports::consensus::log::{Applied, CommittedProposal, ReplicatedMachine, SnapshotStore};

use super::proposer::Handed;
use super::roles::{self, Role};
use super::snapshot::{self, Capture, Current, Stored};
use super::supplies::Supplies;
use super::{Config, Proposal};

/// A snapshot as `OpenRaft` hands it around.
pub(super) type Taken = SnapshotOf<Config, Stored>;

/// Bytes before a proposal's body: the proposing process's epoch.
const EPOCH_BYTES: usize = 8;
/// Leading byte offset of the proposal body inside `Proposal::entry()`
/// (`[kind: 1 byte][epoch: 8 bytes][body...]`).
const ENTRY_BODY_OFFSET: usize = 1 + EPOCH_BYTES;

/// A proposal's bytes: `epoch`, then `body`.
pub(super) fn wrap(epoch: u64, body: &[u8]) -> Proposal {
    Proposal::of(&[&epoch.to_be_bytes(), body])
}

fn split(bytes: &[u8]) -> Option<(u64, &[u8])> {
    let (epoch, body) = bytes.split_first_chunk::<EPOCH_BYTES>()?;
    Some((u64::from_be_bytes(*epoch), body))
}

/// The epoch of the process that proposed `proposal`, and the round.
pub(super) fn round(proposal: Proposal) -> io::Result<(u64, CommittedProposal)> {
    let (epoch, _body) = split(proposal.bytes()).ok_or_else(|| failed(&"malformed proposal"))?;
    let round = CommittedProposal::from_entry_bytes(proposal.into_entry(), ENTRY_BODY_OFFSET);
    Ok((epoch, round))
}

fn failed(error: &impl std::fmt::Display) -> io::Error {
    io::Error::other(error.to_string())
}

type Position = (Option<LogIdOf<Config>>, StoredMembershipOf<Config>);

/// The bridge; clones share their state.
#[derive(Clone)]
pub(crate) struct Bridge {
    machine: Arc<dyn ReplicatedMachine>,
    id: u64,
    epoch: u64,
    position: Arc<Mutex<Position>>,
    store: Arc<dyn SnapshotStore>,
    current: Current,
    /// A follower's snapshot offered to this member while it leads.
    offered: Arc<Mutex<Option<Taken>>>,
    /// The member's metrics, once its Raft runs.
    pub(super) metrics: Arc<OnceLock<WatchReceiverOf<Config, RaftMetrics<Config>>>>,
    /// The rounds with changes this start's proposer was handed.
    handed: Arc<Handed>,
    /// This start's own entries applied: the rounds its machine took as
    /// decided whose entries the applied position reached.
    own_applied: Arc<AtomicU64>,
    /// The term in which the machine is currently promoted as leader (`0` when
    /// following or demoted), shared with the proposer and watcher.
    leader_term: Arc<AtomicU64>,
    /// What says whether the disk has room for a snapshot (ADR-060).
    supplies: Arc<Supplies>,
}

/// Waits for a machine call that reports through `Applied`.
async fn machine_call(call: impl FnOnce(Applied)) -> io::Result<()> {
    let (sender, receiver) = oneshot::channel();
    call(Box::new(move |outcome| {
        // The apply loop may have stopped waiting; nothing to report then.
        let _sent = sender.send(outcome);
    }));
    receiver
        .await
        .map_err(|error| failed(&error))?
        .map_err(|error| failed(&error))
}

impl Bridge {
    pub(crate) fn new(
        machine: Arc<dyn ReplicatedMachine>,
        (id, epoch): (u64, u64),
        store: Arc<dyn SnapshotStore>,
    ) -> Self {
        Self {
            machine,
            id,
            epoch,
            position: Arc::new(Mutex::new((None, StoredMembership::default()))),
            store,
            current: Current::default(),
            offered: Arc::default(),
            metrics: Arc::new(OnceLock::new()),
            handed: Arc::default(),
            own_applied: Arc::default(),
            leader_term: Arc::default(),
            supplies: Arc::default(),
        }
    }

    /// It, asking `supplies` before it writes a snapshot.
    pub(super) fn supplied(self, supplies: &Arc<Supplies>) -> Self {
        let supplies = Arc::clone(supplies);
        Self { supplies, ..self }
    }

    /// Where this start's proposer counts the rounds it is handed.
    pub(super) fn handed(&self) -> Arc<Handed> {
        Arc::clone(&self.handed)
    }

    /// The term in which the machine is currently promoted as leader (`0` when
    /// not leading), shared with the proposer and watcher.
    pub(super) fn leader_term(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.leader_term)
    }

    /// Whether a follower snapshot offered while leading is still staged.
    pub(super) fn has_offered(&self) -> bool {
        self.offered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    /// The store that keeps this member's snapshots.
    pub(super) fn store(&self) -> Arc<dyn SnapshotStore> {
        Arc::clone(&self.store)
    }

    pub(super) const fn epoch(&self) -> u64 {
        self.epoch
    }

    pub(super) fn position(&self) -> Position {
        self.position
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Whether this member leads in `term` now, voting or not.
    fn led_in(&self, term: u64) -> bool {
        self.metrics.get().is_some_and(|metrics| {
            let metrics = metrics.borrow_watched();
            metrics.running_state.is_ok()
                && metrics.current_leader == Some(self.id)
                && metrics.current_term == term
        })
    }

    /// Whether this member leads as a voter in `term` now.
    fn leads_in(&self, term: u64) -> bool {
        self.led_in(term)
            && self.metrics.get().is_some_and(|metrics| {
                roles::held(&metrics.borrow_watched(), self.id) == Some(Role::Voter)
            })
    }

    /// Promotes the machine for `term`, every earlier entry applied. Refuses
    /// promotion if uncommitted local rounds remain from an earlier term so
    /// the leader cannot diverge silently. A promotion that ends after another
    /// member took over is undone: the watcher may have demoted the machine
    /// before it ended, and cleared its term, so it will not demote it again.
    /// A member that leads on without voting keeps the term: it still
    /// proposes the rounds its shards decided.
    async fn promote(
        &self,
        term: u64,
        pending: &mut Vec<CommittedProposal>,
        last_log_id: &mut Option<LogIdOf<Config>>,
    ) -> io::Result<()> {
        self.flush_and_commit(pending, last_log_id).await?;
        if self.handed.total() != self.own_applied.load(Ordering::Acquire) {
            return Err(failed(
                &"uncommitted local rounds remain from an earlier term",
            ));
        }
        self.leader_term.store(term, Ordering::Release);
        if let Err(error) = machine_call(|done| self.machine.promote(done)).await {
            let _cleared =
                self.leader_term
                    .compare_exchange(term, 0, Ordering::AcqRel, Ordering::Acquire);
            return Err(error);
        }
        if self.leader_term.load(Ordering::Acquire) != term || !self.leads_in(term) {
            if !self.led_in(term) {
                let _cleared =
                    self.leader_term
                        .compare_exchange(term, 0, Ordering::AcqRel, Ordering::Acquire);
            }
            self.machine.demote();
        }
        Ok(())
    }

    /// Applies any buffered peer proposals and advances the stored position
    /// only once they succeed. On failure `last_log_id` is cleared so a
    /// surrounding batch cannot commit an unapplied index.
    async fn flush_and_commit(
        &self,
        pending: &mut Vec<CommittedProposal>,
        last_log_id: &mut Option<LogIdOf<Config>>,
    ) -> io::Result<()> {
        if !pending.is_empty() {
            let proposals = std::mem::take(pending);
            if let Err(error) = machine_call(|done| self.machine.apply(proposals, done)).await {
                *last_log_id = None;
                return Err(error);
            }
        }
        self.commit_last_log_id(last_log_id);
        Ok(())
    }
}

impl Bridge {
    fn commit_last_log_id(&self, last_log_id: &mut Option<LogIdOf<Config>>) {
        if let Some(log_id) = last_log_id.take() {
            self.position
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .0 = Some(log_id);
        }
    }

    /// Takes one committed entry: other processes' proposals wait in
    /// `pending` for the machine; this member's blank entry promotes it.
    /// Updates `last_log_id` locally so a batch commits the position once.
    async fn take_entry(
        &self,
        entry: EntryOf<Config>,
        pending: &mut Vec<CommittedProposal>,
        last_log_id: &mut Option<LogIdOf<Config>>,
    ) -> io::Result<()> {
        match entry.payload {
            EntryPayload::Normal(proposal) => {
                let (epoch, round) = round(proposal)?;
                // Only this process's own rounds were applied as decided:
                // members started at once can share an epoch.
                let own = entry.log_id.leader_id.node_id == self.id && epoch == self.epoch;
                if own {
                    // Applied with its batch: a batch that fails stops the
                    // member, as `OpenRaft` stops on a failed apply.
                    self.own_applied.fetch_add(1, Ordering::Release);
                } else {
                    pending.push(round);
                }
                *last_log_id = Some(entry.log_id);
            }
            EntryPayload::Blank => {
                let leader = entry.log_id.leader_id;
                if leader.node_id == self.id && self.leads_in(leader.term) {
                    self.promote(leader.term, pending, last_log_id).await?;
                }
                *last_log_id = Some(entry.log_id);
            }
            EntryPayload::Membership(membership) => {
                self.flush_and_commit(pending, last_log_id).await?;
                let mut position = self.position.lock().unwrap_or_else(PoisonError::into_inner);
                position.0 = Some(entry.log_id);
                position.1 = StoredMembership::new(Some(entry.log_id), membership);
            }
        }
        Ok(())
    }

    async fn drain_entries<Strm>(
        &self,
        entries: &mut Strm,
        pending: &mut Vec<CommittedProposal>,
        last_log_id: &mut Option<LogIdOf<Config>>,
    ) -> io::Result<()>
    where
        Strm: Stream<Item = Result<EntryResponder<Config>, io::Error>> + Unpin + OptionalSend,
    {
        // Entries follow one another from the applied position: a gap is an
        // error, so the position stays before it (`apply` commits it).
        let mut follows = self.contiguity();
        while let Some((entry, responder)) = entries.try_next().await? {
            follows.take(entry.log_id.index)?;
            self.take_entry(entry, pending, last_log_id).await?;
            if let Some(responder) = responder {
                responder.send(());
            }
        }
        Ok(())
    }
}

impl RaftStateMachine<Config> for Bridge {
    type SnapshotData = Stored;
    type SnapshotBuilder = Capture;

    fn applied_state(&mut self) -> impl Future<Output = io::Result<Position>> + Send {
        ready(Ok(self.position()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<Config>, io::Error>> + Unpin + OptionalSend,
    {
        let mut pending: Vec<CommittedProposal> = Vec::new();
        let mut last_log_id = None;
        let outcome = self
            .drain_entries(&mut entries, &mut pending, &mut last_log_id)
            .await;
        self.flush_and_commit(&mut pending, &mut last_log_id)
            .await?;
        outcome
    }

    fn try_create_snapshot_builder(
        &mut self,
        _force: bool,
    ) -> impl Future<Output = Option<Capture>> + Send {
        ready(self.capture())
    }

    fn get_snapshot_builder(&mut self) -> impl Future<Output = Capture> + Send {
        // `OpenRaft` asks through `try_create_snapshot_builder`; this one has
        // no way to decline, so a leader's builder fails instead.
        let capture = self.capture().unwrap_or_else(|| Capture {
            meta: SnapshotMeta::default(),
            source: None,
            store: Arc::clone(&self.store),
            current: self.current.clone(),
        });
        ready(capture)
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Config>,
        snapshot: Stored,
    ) -> io::Result<()> {
        if snapshot::id_of(meta) != snapshot.id() {
            return Err(failed(&"a snapshot stored under another index"));
        }
        self.install(snapshot.id(), Some(meta)).await
    }

    fn get_current_snapshot(&mut self) -> impl Future<Output = io::Result<Option<Taken>>> + Send {
        ready(Ok(self
            .current
            .get()
            .map(|(meta, snapshot)| Snapshot { meta, snapshot })))
    }
}
