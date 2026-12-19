//! The simulated machine: it records the proposals it is handed to apply, in
//! order, and takes no snapshots yet.

use std::sync::{Mutex, PoisonError};

use wf_ports::consensus::log::{
    Applied, Captured, CommittedProposal, ConsensusLogError, ReplicatedMachine, SnapshotSource,
};

#[derive(Default)]
pub(crate) struct Recorder {
    applied: Mutex<Vec<Vec<u8>>>,
}

impl Recorder {
    /// The proposals applied so far, in order.
    pub(crate) fn applied(&self) -> Vec<Vec<u8>> {
        self.applied
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl ReplicatedMachine for Recorder {
    fn apply(&self, proposals: Vec<CommittedProposal>, done: Applied) {
        self.applied
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(
                proposals
                    .iter()
                    .map(|proposal| proposal.as_slice().to_vec()),
            );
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
        done(Err(ConsensusLogError::new(
            "the simulation installs no snapshots yet".to_owned(),
        )));
    }
}
