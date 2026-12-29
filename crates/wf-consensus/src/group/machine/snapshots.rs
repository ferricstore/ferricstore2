//! The bridge's snapshots (ADR-018 phase 3): the newest stored one restored
//! as the member starts, one received installed, and one built at the
//! applied position, of the machine while it follows or of a follower's
//! snapshot offered while it leads. The store's work, and the machine's
//! install, run on a blocking thread unless the store never blocks
//! (ADR-041).

use std::io;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use openraft::type_config::alias::SnapshotMetaOf;
use openraft::{Snapshot, SnapshotMeta};
use tokio::sync::oneshot;
use wf_ports::consensus::log::{Applied, ReplicatedMachine, SnapshotSource};

use super::super::Config;
use super::super::snapshot::{self, Capture, Source, Stored, Unchanged, aside};
use super::{Bridge, Taken, failed, machine_call};

/// Has `machine` install `source`, which it reads as it installs, on a
/// blocking thread unless the snapshot's store never `blocks`; `done`
/// reports back.
fn hand_over(
    machine: Arc<dyn ReplicatedMachine>,
    (source, blocks): (Box<dyn SnapshotSource>, bool),
    done: Applied,
) {
    if blocks {
        drop(tokio::task::spawn_blocking(move || {
            machine.install(source, done);
        }));
    } else {
        machine.install(source, done);
    }
}

impl Bridge {
    /// Installs the newest stored snapshot, if any, before the member
    /// starts: the machine and the applied position become its.
    pub(in super::super) async fn restore(&self) -> io::Result<()> {
        let store = Arc::clone(&self.store);
        let newest = aside(store.blocks(), move || {
            store.newest().map_err(|error| failed(&error))
        });
        let Some(id) = newest.await? else {
            return Ok(());
        };
        self.install(id, None).await
    }

    /// Streams stored snapshot `id` into the machine, a part at a time; one
    /// received (`adopt` names the position it was announced with, which
    /// its head must name too) is then adopted unless a newer one is held.
    /// The machine and the applied position become its.
    pub(super) async fn install(
        &self,
        id: u64,
        adopt: Option<&SnapshotMetaOf<Config>>,
    ) -> io::Result<()> {
        let store = Arc::clone(&self.store);
        let blocks = store.blocks();
        let (meta, length, source) = aside(blocks, move || {
            let mut source = store.open(id).map_err(|error| failed(&error))?;
            let length = source.length();
            let meta = snapshot::read_head(&mut source)?;
            Ok((meta, length, source))
        })
        .await?;
        if adopt.is_some_and(|announced| *announced != meta) {
            return Err(failed(&"a snapshot whose head names another position"));
        }
        let handed_before = self.handed.total();
        let machine = Arc::clone(&self.machine);
        machine_call(|done| hand_over(machine, (source, blocks), done)).await?;
        *self.position.lock().unwrap_or_else(PoisonError::into_inner) =
            (meta.last_log_id, meta.last_membership.clone());
        // Replacing the machine wipes any uncommitted local rounds handed
        // before `install` began; reconcile `own_applied` unless another round
        // was handed concurrently during installation.
        if self.handed.total() == handed_before {
            self.own_applied.store(handed_before, Ordering::Release);
        }
        let stored = Stored::new(Arc::clone(&self.store), id, length);
        self.current.keep((meta, stored), adopt.is_some()).await?;
        Ok(())
    }

    /// Offers `snapshot`, which another member took of committed entries
    /// this member applied, for this member to keep while it leads.
    pub(in super::super) fn offer(&self, snapshot: Taken) {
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
    /// serves as the leader's, or holds a round this start decided whose
    /// entry it has not applied (a demoted leader's may, ADR-041), one of
    /// the snapshot offered, if it is newer than this member's. None too
    /// while the disk has no room for one (ADR-060).
    pub(super) fn capture(&self) -> Option<Capture> {
        let offered = self
            .offered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let handed = self.handed.total();
        let settled = handed == self.own_applied.load(Ordering::Acquire);
        let (sender, receiver) = oneshot::channel();
        // Its turn before the capture, which is not free either.
        let turn = settled.then(|| self.supplies.writes_own()).flatten();
        let started = turn.is_some()
            && self.machine.snapshot(Box::new(move |captured| {
                // The builder may have been dropped; nothing waits then.
                let _sent = sender.send(captured);
            }));
        let (meta, source) = if let Some(turn) = turn.filter(|_| started) {
            let (last_log_id, last_membership) = self.position();
            let meta = SnapshotMeta {
                last_log_id,
                last_membership,
            };
            let unchanged = Unchanged {
                handed: Arc::clone(&self.handed),
                at: handed,
            };
            (meta, Source::Machine(receiver, unchanged, turn))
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
}
