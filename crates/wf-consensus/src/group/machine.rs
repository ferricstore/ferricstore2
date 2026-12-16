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
//! instead, so it can drop its log behind it.

mod contiguity;
#[cfg(test)]
mod tests;

use std::future::{Future, ready};
use std::io;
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

use super::snapshot::{self, Capture, Current, Source, Stored, aside};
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
        }
    }

    /// Installs the newest stored snapshot, if any, before the member
    /// starts: the machine and the applied position become its.
    pub(super) async fn restore(&self) -> io::Result<()> {
        let store = Arc::clone(&self.store);
        let Some(id) = aside(move || store.newest().map_err(|error| failed(&error))).await? else {
            return Ok(());
        };
        self.install(id, None).await
    }

    /// Streams stored snapshot `id` into the machine, a part at a time on a
    /// blocking thread; one received (`adopt` names the position it was
    /// announced with, which its head must name too) is then adopted unless
    /// a newer one is held. The machine and the applied position become
    /// its.
    async fn install(&self, id: u64, adopt: Option<&SnapshotMetaOf<Config>>) -> io::Result<()> {
        let store = Arc::clone(&self.store);
        let (meta, length, source) = aside(move || {
            let mut source = store.open(id).map_err(|error| failed(&error))?;
            let length = source.length();
            let meta = snapshot::read_head(&mut source)?;
            Ok((meta, length, source))
        })
        .await?;
        if adopt.is_some_and(|announced| *announced != meta) {
            return Err(failed(&"a snapshot whose head names another position"));
        }
        let machine = Arc::clone(&self.machine);
        machine_call(|done| {
            // The machine reads the file as it installs; done reports back.
            drop(tokio::task::spawn_blocking(move || {
                machine.install(source, done);
            }));
        })
        .await?;
        *self.position.lock().unwrap_or_else(PoisonError::into_inner) =
            (meta.last_log_id, meta.last_membership.clone());
        let stored = Stored::new(Arc::clone(&self.store), id, length);
        self.current.keep((meta, stored), adopt.is_some()).await?;
        Ok(())
    }

    /// Offers `snapshot`, which another member took of committed entries
    /// this member applied, for this member to keep while it leads.
    pub(super) fn offer(&self, snapshot: Taken) {
        *self.offered.lock().unwrap_or_else(PoisonError::into_inner) = Some(snapshot);
    }

    /// Whether `meta` is past the newest snapshot this member holds: an
    /// older one would leave it sending a snapshot its log no longer
    /// follows.
    fn newer(&self, meta: &SnapshotMetaOf<Config>) -> bool {
        let held = self
            .current
            .get()
            .and_then(|(held, _)| held.last_log_id.map(|log_id| log_id.index));
        meta.last_log_id.map(|log_id| log_id.index) > held
    }

    /// A builder of a snapshot at the applied position; while the machine
    /// serves as the leader's, one of the snapshot offered, if it is newer
    /// than this member's.
    fn capture(&self) -> Option<Capture> {
        let offered = self
            .offered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let (sender, receiver) = oneshot::channel();
        let started = self.machine.snapshot(Box::new(move |captured| {
            // The builder may have been dropped; nothing waits then.
            let _sent = sender.send(captured);
        }));
        let (meta, source) = if started {
            let (last_log_id, last_membership) = self.position();
            let meta = SnapshotMeta {
                last_log_id,
                last_membership,
            };
            (meta, Source::Machine(receiver))
        } else {
            let Snapshot { meta, snapshot } =
                offered.filter(|offered| self.newer(&offered.meta))?;
            (meta, Source::Offered(snapshot))
        };
        Some(Capture {
            meta,
            source: Some(source),
            store: Arc::clone(&self.store),
            current: self.current.clone(),
        })
    }

    /// The store that keeps this member's snapshots.
    pub(super) fn store(&self) -> Arc<dyn SnapshotStore> {
        Arc::clone(&self.store)
    }

    pub(super) const fn epoch(&self) -> u64 {
        self.epoch
    }

    fn position(&self) -> Position {
        self.position
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Whether this member leads in `term` now.
    fn leads_in(&self, term: u64) -> bool {
        self.metrics.get().is_some_and(|metrics| {
            let metrics = metrics.borrow_watched();
            metrics.running_state.is_ok()
                && metrics.current_leader == Some(self.id)
                && metrics.current_term == term
        })
    }

    /// Promotes the machine for `term`, every earlier entry applied. A
    /// promotion that ends after another member took over is undone: the
    /// watcher may have demoted the machine before it ended.
    async fn promote(
        &self,
        term: u64,
        pending: &mut Vec<CommittedProposal>,
        last_log_id: &mut Option<LogIdOf<Config>>,
    ) -> io::Result<()> {
        self.flush_and_commit(pending, last_log_id).await?;
        machine_call(|done| self.machine.promote(done)).await?;
        if !self.leads_in(term) {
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
                let (epoch, _body) =
                    split(proposal.bytes()).ok_or_else(|| failed(&"malformed proposal"))?;
                // Only this process's own rounds were applied as decided:
                // members started at once can share an epoch.
                let own = entry.log_id.leader_id.node_id == self.id && epoch == self.epoch;
                if !own {
                    pending.push(CommittedProposal::from_entry_bytes(
                        proposal.into_entry(),
                        ENTRY_BODY_OFFSET,
                    ));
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
