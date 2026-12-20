//! A machine that decided rounds holds them before the log commits them
//! (ADR-041): a leader's shards apply a round as they decide it, then hand
//! it to the proposer. Until the bridge applied as many of this start's own
//! entries as rounds were handed on, the machine holds rounds past the
//! applied position, so a snapshot of it would carry a round that may
//! never commit, and a member restored from it would hold that round.

use std::sync::PoisonError;

use openraft::storage::RaftSnapshotBuilder;

use wf_ports::consensus::log::EntryId;

use super::super::super::codec;
use super::super::super::snapshot::Capture;
use super::{Bridge, TestResult, at, bridge, captured, hold};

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

/// With no snapshot held, such a build fails instead.
#[test]
fn a_round_handed_while_the_machine_was_written_fails_a_first_build() -> TestResult {
    let (bridge, _machine) = bridge(false)?;
    let mut capture = captured_at_8(&bridge)?;
    bridge.handed().add(0);
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    assert!(runtime.block_on(capture.build_snapshot()).is_err());
    assert_eq!(bridge.store().newest()?, None);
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
