//! A machine that decided rounds holds them before the log commits them
//! (ADR-041): a leader's shards apply a round as they decide it, then hand
//! it to the proposer. Until the bridge applied as many of this start's own
//! entries as rounds were handed on, the machine holds rounds past the
//! applied position, so a snapshot of it would carry a round that may
//! never commit, and a member restored from it would hold that round.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, PoisonError};

use openraft::storage::RaftSnapshotBuilder;
use openraft::type_config::TypeConfigExt;

use wf_ports::consensus::log::{
    Applied, Captured, CommittedProposal, EntryId, ReplicatedMachine, SnapshotSource,
};

use super::super::super::codec;
use super::super::super::proposer::Handed;
use super::super::super::snapshot::Capture;
use super::{Bridge, TestResult, at, bridge, captured, hold, received, store};

/// This start's own round at `index`, proposed by member 1 with epoch 7.
fn own(index: u64) -> openraft::type_config::alias::EntryOf<crate::group::Config> {
    openraft::Entry {
        log_id: codec::log_id(EntryId {
            term: 2,
            node: 1,
            index,
        }),
        payload: openraft::EntryPayload::Normal(super::super::wrap(7, b"round")),
    }
}

/// A demoted leader whose round is not applied yet, or never will be,
/// takes no snapshot of its machine; once the bridge applied its round it
/// captures its machine at the position that holds it.
#[test]
fn a_machine_holding_a_round_not_applied_is_not_captured() -> TestResult {
    let (bridge, _machine) = bridge(false)?;
    bridge.handed().add(3);
    assert!(bridge.capture().is_none());
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    runtime.block_on(bridge.take(own(4), &mut Vec::new()))?;
    assert_eq!(captured(&bridge), Some((Some(4), true)));
    bridge.handed().add(3);
    assert!(bridge.capture().is_none());
    Ok(())
}

/// A leader that is to hand leadership on waits for every round its machine
/// decided, however long one takes, since one that comes later is lost
/// (ADR-020). Once a round was lost it waits for none: the node is stopped.
#[test]
fn leadership_is_handed_on_once_every_round_decided_is_applied() -> TestResult {
    let (bridge, _machine) = bridge(false)?;
    assert!(bridge.rests(2), "it decided nothing");
    bridge.handed().add(3);
    bridge.handed().add(4);
    assert!(!bridge.rests(2));
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    runtime.block_on(bridge.take(own(4), &mut Vec::new()))?;
    assert!(!bridge.rests(2), "the second is on its way");
    runtime.block_on(bridge.take(own(5), &mut Vec::new()))?;
    assert!(bridge.rests(2));
    bridge.handed().add(3);
    assert!(!bridge.rests(2));
    bridge.handed().lose();
    assert!(bridge.rests(2), "nobody waits for a node that is stopped");
    Ok(())
}

/// A bridge that applied up to 8, its machine captured there.
fn captured_at_8(bridge: &Bridge) -> TestResult<Capture> {
    let store = bridge.store();
    bridge
        .position
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .0 = at(&store, 8).meta.last_log_id;
    let capture = bridge.capture().ok_or("no capture")?;
    Ok(capture)
}

/// A round handed on while the machine was written out may be in what was
/// written, past the position it was written at: the build keeps the
/// snapshot held, and adopts nothing.
#[test]
fn a_round_handed_while_the_machine_was_written_keeps_the_held_snapshot() -> TestResult {
    let (bridge, _machine) = bridge(false)?;
    let store = bridge.store();
    hold(&bridge, at(&store, 5))?;
    let mut capture = captured_at_8(&bridge)?;
    bridge.handed().add(0);
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    let built = runtime.block_on(capture.build_snapshot())?;
    assert_eq!(built.meta.last_log_id.map(|log_id| log_id.index), Some(5));
    assert_eq!(built.snapshot.id(), 5);
    assert_eq!(store.newest()?, None);
    Ok(())
}

/// With no snapshot held yet, such a build returns an empty default snapshot
/// without failing so `OpenRaft` clears `building_snapshot` instead of
/// fatally halting its core.
#[test]
fn a_round_handed_while_the_machine_was_written_returns_empty_first_build() -> TestResult {
    let (bridge, _machine) = bridge(false)?;
    let mut capture = captured_at_8(&bridge)?;
    bridge.handed().add(0);
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    let built = runtime.block_on(capture.build_snapshot())?;
    assert_eq!(built.meta, openraft::SnapshotMeta::default());
    assert_eq!(built.snapshot.id(), 0);
    assert_eq!(built.snapshot.length(), 0);
    assert_eq!(bridge.store().newest()?, None);
    Ok(())
}

/// Member 1's blank entry for `term` at `index`.
pub(super) fn blank(
    term: u64,
    index: u64,
) -> openraft::type_config::alias::EntryOf<crate::group::Config> {
    openraft::Entry {
        log_id: codec::log_id(EntryId {
            term,
            node: 1,
            index,
        }),
        payload: openraft::EntryPayload::Blank,
    }
}

/// Promoting a member while uncommitted local rounds from an earlier term
/// remain (`handed != own_applied`) is refused so local state cannot diverge.
#[test]
fn promote_refuses_when_uncommitted_local_rounds_remain() -> TestResult {
    let (bridge, _machine) = bridge(false)?;
    let mut metrics = openraft::RaftMetrics::new_initial(1);
    let voters = BTreeSet::from([1]);
    metrics.current_leader = Some(1);
    metrics.current_term = 4;
    metrics.membership_config = Arc::new(openraft::StoredMembership::new(
        None,
        openraft::Membership::new(vec![voters.clone()], voters)?,
    ));
    let (_publish, watched) = <crate::group::Config as TypeConfigExt>::watch_channel(metrics);
    let _set = bridge.metrics.set(watched);
    bridge.handed().add(0);
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    let err = runtime.block_on(bridge.take(blank(4, 9), &mut Vec::new()));
    assert!(
        err.is_err(),
        "must refuse promotion with uncommitted rounds"
    );
    assert_eq!(bridge.leading().term().load(Ordering::Acquire), 0);
    Ok(())
}

/// A member leading as a non-voting replica does not satisfy `leads_in` and
/// does not promote its machine when applying its blank entry.
#[test]
fn non_voter_leader_is_not_promoted() -> TestResult {
    let (bridge, _machine) = bridge(false)?;
    let mut metrics = openraft::RaftMetrics::new_initial(1);
    metrics.current_leader = Some(1);
    metrics.current_term = 5;
    metrics.membership_config = Arc::new(openraft::StoredMembership::new(
        None,
        openraft::Membership::new(vec![BTreeSet::from([2])], BTreeSet::from([1, 2]))?,
    ));
    let (_publish, watched) = <crate::group::Config as TypeConfigExt>::watch_channel(metrics);
    let _set = bridge.metrics.set(watched);
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    runtime.block_on(bridge.take(blank(5, 10), &mut Vec::new()))?;
    assert_eq!(bridge.leading().term().load(Ordering::Acquire), 0);
    Ok(())
}

/// Installing a snapshot replaces the machine's state and wipes uncommitted
/// local rounds handed before installation, reconciling `own_applied` with
/// `handed` so subsequent captures and promotions succeed.
#[test]
fn install_reconciles_own_applied_allowing_capture_and_promote() -> TestResult {
    let (bridge, _machine) = bridge(false)?;
    let mut metrics = openraft::RaftMetrics::new_initial(1);
    let voters = BTreeSet::from([1]);
    metrics.current_leader = Some(1);
    metrics.current_term = 6;
    metrics.membership_config = Arc::new(openraft::StoredMembership::new(
        None,
        openraft::Membership::new(vec![voters.clone()], voters)?,
    ));
    let (_publish, watched) = <crate::group::Config as TypeConfigExt>::watch_channel(metrics);
    let _set = bridge.metrics.set(watched);
    bridge.handed().add(0);
    assert!(bridge.capture().is_none());
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    let before_install = runtime.block_on(bridge.take(blank(6, 11), &mut Vec::new()));
    assert!(before_install.is_err());
    assert_eq!(bridge.leading().term().load(Ordering::Acquire), 0);

    let snap = received(&bridge.store(), 12)?;
    runtime.block_on(bridge.install(snap.snapshot.id(), Some(&snap.meta)))?;
    assert_eq!(captured(&bridge), Some((Some(12), true)));

    runtime.block_on(bridge.take(blank(6, 13), &mut Vec::new()))?;
    assert_eq!(bridge.leading().term().load(Ordering::Acquire), 6);
    Ok(())
}

/// A machine that simulates a concurrent round handed while `install` runs.
#[derive(Default)]
struct HandingDuringInstall {
    handed: OnceLock<Arc<Handed>>,
}

impl ReplicatedMachine for HandingDuringInstall {
    fn apply(&self, _proposals: Vec<CommittedProposal>, done: Applied) {
        done(Ok(()));
    }
    fn promote(&self, done: Applied) {
        done(Ok(()));
    }
    fn demote(&self) {}
    fn snapshot(&self, _done: Captured) -> bool {
        true
    }
    fn install(&self, _snapshot: Box<dyn SnapshotSource>, done: Applied) {
        if let Some(handed) = self.handed.get() {
            handed.add(0);
        }
        done(Ok(()));
    }
}

/// If a round is handed concurrently while `Bridge::install` runs,
/// `own_applied` is not reconciled to the new `handed` count so capture and
/// promotion remain conservatively blocked.
#[test]
fn install_does_not_reconcile_when_round_handed_concurrently() -> TestResult {
    let machine = Arc::new(HandingDuringInstall::default());
    let bridge = Bridge::new(Arc::clone(&machine) as _, (1, 7), store()?);
    let _set = machine.handed.set(bridge.handed());
    let mut metrics = openraft::RaftMetrics::new_initial(1);
    let voters = BTreeSet::from([1]);
    metrics.current_leader = Some(1);
    metrics.current_term = 7;
    metrics.membership_config = Arc::new(openraft::StoredMembership::new(
        None,
        openraft::Membership::new(vec![voters.clone()], voters)?,
    ));
    let (_publish, watched) = <crate::group::Config as TypeConfigExt>::watch_channel(metrics);
    let _set = bridge.metrics.set(watched);
    bridge.handed().add(0);

    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    let snap = received(&bridge.store(), 14)?;
    runtime.block_on(bridge.install(snap.snapshot.id(), Some(&snap.meta)))?;
    assert!(bridge.capture().is_none());
    let err = runtime.block_on(bridge.take(blank(7, 15), &mut Vec::new()));
    assert!(err.is_err());
    assert_eq!(bridge.leading().term().load(Ordering::Acquire), 0);
    Ok(())
}

/// A machine during whose promotion the watcher learns that the term is
/// over: its demotion comes before the machine serves, so it does nothing.
#[derive(Default)]
struct EndedWhilePromoted {
    leader_term: OnceLock<Arc<AtomicU64>>,
    serving: AtomicBool,
}

impl ReplicatedMachine for EndedWhilePromoted {
    fn apply(&self, _proposals: Vec<CommittedProposal>, done: Applied) {
        done(Ok(()));
    }
    fn promote(&self, done: Applied) {
        if let Some(leader_term) = self.leader_term.get() {
            leader_term.store(0, Ordering::Release);
        }
        self.demote();
        self.serving.store(true, Ordering::Release);
        done(Ok(()));
    }
    fn demote(&self) {
        self.serving.store(false, Ordering::Release);
    }
    fn snapshot(&self, _done: Captured) -> bool {
        false
    }
    fn install(&self, _snapshot: Box<dyn SnapshotSource>, done: Applied) {
        done(Ok(()));
    }
}

/// The watcher hears of the end of a term just before the bridge's metrics
/// say so (`OpenRaft` publishes them one after the other): a promotion that
/// ends in between is undone, since the watcher will not demote a machine
/// whose term it already cleared.
#[test]
fn a_promotion_whose_term_the_watcher_ended_meanwhile_is_undone() -> TestResult {
    let machine = Arc::new(EndedWhilePromoted::default());
    let bridge = Bridge::new(Arc::clone(&machine) as _, (1, 7), store()?);
    let _set = machine.leader_term.set(bridge.leading().term());
    let mut metrics = openraft::RaftMetrics::new_initial(1);
    let voters = BTreeSet::from([1]);
    metrics.current_leader = Some(1);
    metrics.current_term = 4;
    metrics.membership_config = Arc::new(openraft::StoredMembership::new(
        None,
        openraft::Membership::new(vec![voters.clone()], voters)?,
    ));
    let (_publish, watched) = <crate::group::Config as TypeConfigExt>::watch_channel(metrics);
    let _set = bridge.metrics.set(watched);
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    runtime.block_on(bridge.take(blank(4, 9), &mut Vec::new()))?;
    assert!(!machine.serving.load(Ordering::Acquire));
    Ok(())
}

impl Bridge {
    /// The rounds handed on since the member started, as the bridge sees
    /// them counted.
    fn handed_total(&self) -> u64 {
        self.handed().total()
    }
}

/// Counting a lane twice counts both.
#[test]
fn rounds_are_counted_per_lane_and_summed() -> TestResult {
    let (bridge, _machine) = bridge(false)?;
    bridge.handed().add(0);
    bridge.handed().add(0);
    bridge.handed().add(u16::MAX);
    assert_eq!(bridge.handed_total(), 3);
    Ok(())
}
