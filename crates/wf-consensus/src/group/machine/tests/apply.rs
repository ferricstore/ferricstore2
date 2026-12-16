//! The bridge applies committed entries one index after another (ADR-018):
//! an entry that does not follow the one before it, or the applied
//! position, stops the member with a storage error rather than moving
//! its applied position past entries it never took. `OpenRaft` checks that
//! an apply reached the last index of its batch in debug builds only, and
//! a release build reports the batch applied whatever the stream held.
//! These tests drive the bridge's own `apply`, so they do not depend on
//! that check.

use std::collections::BTreeSet;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use futures_util::stream::{self, Stream};
use openraft::storage::{EntryResponder, RaftStateMachine};
use openraft::type_config::alias::{EntryOf, LogIdOf};
use openraft::{EntryPayload, Membership};
use tokio::runtime::Runtime;
use wf_ports::consensus::log::{
    Applied, Captured, CommittedProposal, ConsensusLogError, EntryId, ReplicatedMachine,
    SnapshotSource,
};

use super::{Bridge, TestResult, bridge, codec, received, store};
use crate::group::{Config, Proposal};

fn log_id(index: u64) -> LogIdOf<Config> {
    codec::log_id(EntryId {
        term: 3,
        node: 2,
        index,
    })
}

/// A committed blank entry of another member's term.
fn blank(index: u64) -> EntryOf<Config> {
    openraft::Entry {
        log_id: log_id(index),
        payload: EntryPayload::Blank,
    }
}

fn membership(index: u64) -> TestResult<EntryOf<Config>> {
    let voters = BTreeSet::from([1, 2]);
    Ok(openraft::Entry {
        log_id: log_id(index),
        payload: EntryPayload::Membership(Membership::new(vec![voters.clone()], voters)?),
    })
}

type Items = Vec<io::Result<EntryOf<Config>>>;

/// The entries as `OpenRaft` hands them to `apply`, in order.
fn stream_of(
    items: Items,
) -> impl Stream<Item = Result<EntryResponder<Config>, io::Error>> + Unpin {
    stream::iter(
        items
            .into_iter()
            .map(|item| item.map(|entry| (entry, None))),
    )
}

fn entries(indexes: impl IntoIterator<Item = u64>) -> Items {
    indexes.into_iter().map(|index| Ok(blank(index))).collect()
}

/// Applies `items` and answers whether it succeeded, with the index of the
/// applied position after it.
fn applied(
    runtime: &Runtime,
    bridge: &mut Bridge,
    items: Items,
) -> TestResult<(bool, Option<u64>)> {
    let outcome = runtime.block_on(bridge.apply(stream_of(items)));
    let (position, _) = runtime.block_on(bridge.applied_state())?;
    Ok((outcome.is_ok(), position.map(|log_id| log_id.index)))
}

#[test]
fn a_batch_that_skips_an_index_stops_at_the_last_entry_before_the_gap() -> TestResult {
    let runtime = Runtime::new()?;
    let (mut bridge, _machine) = bridge(false)?;
    // Entry 7 is missing: the batch is refused, entries 5 and 6 stay applied.
    assert_eq!(
        applied(&runtime, &mut bridge, entries([5, 6, 8, 9]))?,
        (false, Some(6))
    );
    // The same at the second entry.
    let (mut other, _machine) = self::bridge(false)?;
    assert_eq!(
        applied(&runtime, &mut other, entries([5, 7]))?,
        (false, Some(5))
    );
    Ok(())
}

#[test]
fn a_stream_whose_second_entry_fails_to_read_stops_at_the_first() -> TestResult {
    let runtime = Runtime::new()?;
    let (mut bridge, _machine) = bridge(false)?;
    let items: Items = vec![
        Ok(blank(5)),
        Err(io::Error::other("entry 6 cannot be read back")),
        Ok(blank(7)),
    ];
    assert_eq!(applied(&runtime, &mut bridge, items)?, (false, Some(5)));
    Ok(())
}

/// A batch starts at the index after the applied position: a stream that
/// ended before its batch did (the bug that left the next batch starting
/// past entries never applied) is caught by the batch that follows.
#[test]
fn a_batch_must_start_at_the_entry_after_the_applied_position() -> TestResult {
    let runtime = Runtime::new()?;
    let (mut bridge, _machine) = bridge(false)?;
    assert_eq!(
        applied(&runtime, &mut bridge, entries(5..7))?,
        (true, Some(6))
    );
    // OpenRaft took 7 for applied and asks for 8: entry 7 is missing.
    assert_eq!(
        applied(&runtime, &mut bridge, entries(8..10))?,
        (false, Some(6))
    );
    assert_eq!(
        applied(&runtime, &mut bridge, entries(5..7))?,
        (false, Some(6)),
        "applied entries are not applied again"
    );
    assert_eq!(
        applied(&runtime, &mut bridge, entries(7..9))?,
        (true, Some(8))
    );
    Ok(())
}

#[test]
fn whole_batches_apply_in_order_whatever_their_entries_hold() -> TestResult {
    let runtime = Runtime::new()?;
    let (mut bridge, _machine) = bridge(false)?;
    // The first batch of a bridge that applied nothing may start anywhere:
    // a log purged behind a snapshot starts after it.
    assert_eq!(
        applied(&runtime, &mut bridge, entries(40..43))?,
        (true, Some(42))
    );
    assert_eq!(
        applied(&runtime, &mut bridge, Vec::new())?,
        (true, Some(42))
    );
    let mut items = vec![Ok(blank(43)), Ok(membership(44)?)];
    items.extend(entries(45..47));
    assert_eq!(applied(&runtime, &mut bridge, items)?, (true, Some(46)));
    // A batch of one membership entry moves the position at once.
    assert_eq!(
        applied(&runtime, &mut bridge, vec![Ok(membership(47)?)])?,
        (true, Some(47))
    );
    assert_eq!(
        applied(&runtime, &mut bridge, entries(48..49))?,
        (true, Some(48))
    );
    Ok(())
}

#[test]
fn after_an_installed_snapshot_a_batch_starts_after_its_last_entry() -> TestResult {
    let runtime = Runtime::new()?;
    let (mut bridge, _machine) = bridge(false)?;
    assert_eq!(
        applied(&runtime, &mut bridge, entries(1..4))?,
        (true, Some(3))
    );
    let snapshot = received(&bridge.store(), 52)?;
    runtime.block_on(bridge.install_snapshot(&snapshot.meta, snapshot.snapshot))?;
    assert_eq!(
        applied(&runtime, &mut bridge, entries(54..56))?,
        (false, Some(52))
    );
    assert_eq!(
        applied(&runtime, &mut bridge, entries(53..56))?,
        (true, Some(55))
    );
    Ok(())
}

/// A machine that records every proposal body it applied and can fail apply.
#[derive(Default)]
struct RecordingMachine {
    applied: Mutex<Vec<Vec<u8>>>,
    fail: AtomicBool,
}

impl RecordingMachine {
    fn bodies(&self) -> Vec<Vec<u8>> {
        self.applied
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl ReplicatedMachine for RecordingMachine {
    fn apply(&self, proposals: Vec<CommittedProposal>, done: Applied) {
        if self.fail.load(Ordering::SeqCst) {
            return done(Err(ConsensusLogError::new("apply failed".to_owned())));
        }
        self.applied
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(proposals.into_iter().map(|p| p.as_slice().to_vec()));
        done(Ok(()));
    }

    fn promote(&self, done: Applied) {
        done(Ok(()));
    }

    fn demote(&self) {}

    fn snapshot(&self, _done: Captured) -> bool {
        false
    }

    fn install(&self, _snapshot: Box<dyn SnapshotSource>, done: Applied) {
        done(Ok(()));
    }
}

fn peer_normal(index: u64, body: &[u8]) -> EntryOf<Config> {
    let epoch = 99_u64.to_be_bytes();
    openraft::Entry {
        log_id: log_id(index),
        payload: EntryPayload::Normal(Proposal::of(&[&epoch, body])),
    }
}

fn recording_bridge() -> TestResult<(Bridge, Arc<RecordingMachine>)> {
    let machine = Arc::new(RecordingMachine::default());
    let bridge = Bridge::new(Arc::clone(&machine) as _, (1, 7), store()?);
    Ok((bridge, machine))
}

#[test]
fn a_mid_batch_error_flushes_pending_peer_proposals_before_committing_position() -> TestResult {
    let runtime = Runtime::new()?;
    let (mut bridge, machine) = recording_bridge()?;
    let items: Items = vec![
        Ok(peer_normal(5, b"p5")),
        Ok(peer_normal(6, b"p6")),
        Err(io::Error::other("entry 7 cannot be read back")),
    ];
    assert_eq!(applied(&runtime, &mut bridge, items)?, (false, Some(6)));
    assert_eq!(machine.bodies(), vec![b"p5".to_vec(), b"p6".to_vec()]);
    Ok(())
}

#[test]
fn a_contiguity_gap_flushes_pending_peer_proposals_before_committing_position() -> TestResult {
    let runtime = Runtime::new()?;
    let (mut bridge, machine) = recording_bridge()?;
    let items: Items = vec![
        Ok(peer_normal(5, b"p5")),
        Ok(peer_normal(6, b"p6")),
        Ok(peer_normal(8, b"p8")),
    ];
    assert_eq!(applied(&runtime, &mut bridge, items)?, (false, Some(6)));
    assert_eq!(machine.bodies(), vec![b"p5".to_vec(), b"p6".to_vec()]);
    Ok(())
}

#[test]
fn a_membership_entry_flushes_earlier_proposals_before_advancing_position() -> TestResult {
    let runtime = Runtime::new()?;
    let (mut bridge, machine) = recording_bridge()?;
    let items: Items = vec![
        Ok(peer_normal(5, b"p5")),
        Ok(membership(6)?),
        Err(io::Error::other("entry 7 failed")),
    ];
    assert_eq!(applied(&runtime, &mut bridge, items)?, (false, Some(6)));
    assert_eq!(machine.bodies(), vec![b"p5".to_vec()]);
    Ok(())
}

#[test]
fn a_machine_apply_failure_does_not_advance_the_applied_position() -> TestResult {
    let runtime = Runtime::new()?;
    let (mut bridge, machine) = recording_bridge()?;
    assert_eq!(
        applied(&runtime, &mut bridge, vec![Ok(peer_normal(5, b"p5"))])?,
        (true, Some(5))
    );
    machine.fail.store(true, Ordering::SeqCst);
    assert_eq!(
        applied(&runtime, &mut bridge, vec![Ok(peer_normal(6, b"p6"))])?,
        (false, Some(5))
    );
    assert_eq!(
        applied(
            &runtime,
            &mut bridge,
            vec![Ok(peer_normal(6, b"p6")), Ok(membership(7)?)]
        )?,
        (false, Some(5))
    );
    assert_eq!(machine.bodies(), vec![b"p5".to_vec()]);
    Ok(())
}
