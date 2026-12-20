//! A snapshot store that never blocks (ADR-041) has the bridge's snapshot
//! work done on the task that asks: the test store refuses work done on
//! another thread, as work handed to a blocking thread would be.

use std::io::Read;
use std::sync::{Arc, Mutex, PoisonError};

use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
use wf_ports::consensus::log::{
    Applied, Captured, CommittedProposal, ConsensusLogError, ReplicatedMachine, SnapshotSource,
    SnapshotStore,
};

use super::super::super::testing::Nonblocking;
use super::{Bridge, TestResult, Written, at, received};

/// A machine whose capture writes `captured`, and whose install reads its
/// snapshot to the end.
#[derive(Default)]
struct Reading {
    installed: Mutex<Vec<u8>>,
}

impl Reading {
    fn installed(&self) -> Vec<u8> {
        self.installed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl ReplicatedMachine for Reading {
    fn apply(&self, _proposals: Vec<CommittedProposal>, done: Applied) {
        done(Ok(()));
    }

    fn promote(&self, done: Applied) {
        done(Ok(()));
    }

    fn demote(&self) {}

    fn snapshot(&self, done: Captured) -> bool {
        done(Ok(Box::new(Written(b"captured"))));
        true
    }

    fn install(&self, mut snapshot: Box<dyn SnapshotSource>, done: Applied) {
        let mut bytes = Vec::new();
        match snapshot.read_to_end(&mut bytes) {
            Ok(_) => {
                *self
                    .installed
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = bytes;
                done(Ok(()));
            }
            Err(error) => done(Err(ConsensusLogError::new(error.to_string()))),
        }
    }
}

/// A follower's snapshot built at 40 is stored and adopted, the leader's
/// at 52 installed, and a restart restores 52, each on the thread that
/// asked: the runtime's only one.
#[test]
fn a_store_that_never_blocks_has_snapshots_built_installed_and_restored_where_asked() -> TestResult
{
    let store: Arc<dyn SnapshotStore> = Arc::new(Nonblocking::new());
    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    let machine = Arc::new(Reading::default());
    let bridge = Bridge::new(Arc::clone(&machine) as _, (1, 7), Arc::clone(&store));
    bridge
        .position
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .0 = at(&store, 40).meta.last_log_id;
    let mut capture = bridge.capture().ok_or("no capture")?;
    runtime.block_on(capture.build_snapshot())?;
    assert_eq!(store.newest()?, Some(40));
    let newer = received(&store, 52)?;
    let mut installing = bridge.clone();
    runtime.block_on(installing.install_snapshot(&newer.meta, newer.snapshot))?;
    assert_eq!(machine.installed(), b"installed");
    assert_eq!(store.newest()?, Some(52));
    let restarted = Arc::new(Reading::default());
    let again = Bridge::new(Arc::clone(&restarted) as _, (1, 8), Arc::clone(&store));
    runtime.block_on(again.restore())?;
    assert_eq!(restarted.installed(), b"installed");
    Ok(())
}
