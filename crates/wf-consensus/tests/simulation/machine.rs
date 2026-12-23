//! The simulated machine (ADR-041), kept to the port as a node's shards
//! keep it: it records the writes it holds, in order. While it serves as
//! the leader's it takes each write as the leader decides it, before the
//! write is proposed, and takes no snapshot; the bridge then hands it only
//! the writes of other starts and members. A snapshot holds every write
//! it holds when asked, as a node's export holds whatever its shards hold,
//! and installing one replaces them. A machine told to stop serving, as a
//! node's is before it hands leadership on, takes no more writes.

use std::io::Read;
use std::sync::{Mutex, MutexGuard, PoisonError};

use wf_ports::consensus::log::{
    Applied, Capture, Captured, CommittedProposal, ConsensusLogError, ReplicatedMachine,
    SnapshotSource, SnapshotWrite,
};

#[derive(Default)]
struct Held {
    writes: Vec<Vec<u8>>,
    serving: bool,
    /// Told to stop serving: it takes no more writes, leader or not.
    stopped: bool,
    installs: usize,
}

#[derive(Default)]
pub(crate) struct Recorder {
    held: Mutex<Held>,
}

impl Recorder {
    fn lock(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The writes it holds, in order.
    pub(crate) fn applied(&self) -> Vec<Vec<u8>> {
        self.lock().writes.clone()
    }

    /// The snapshots it installed.
    pub(crate) fn installs(&self) -> usize {
        self.lock().installs
    }

    /// Whether it takes writes: it serves as the leader's and was not
    /// told to stop.
    pub(crate) fn serves(&self) -> bool {
        let held = self.lock();
        held.serving && !held.stopped
    }

    /// Takes no more writes, as a node's machine before it hands
    /// leadership on (`wf-node` `Replicas::stop_serving`).
    pub(crate) fn stop_serving(&self) {
        self.lock().stopped = true;
    }

    /// Takes `write` as a leader's shard takes a round it decided, before
    /// the round is proposed; refuses it, false, unless it takes writes.
    pub(crate) fn decide(&self, write: Vec<u8>) -> bool {
        let mut held = self.lock();
        let takes = held.serving && !held.stopped;
        if takes {
            held.writes.push(write);
        }
        takes
    }
}

fn failed(error: &dyn std::fmt::Display) -> ConsensusLogError {
    ConsensusLogError::new(error.to_string())
}

/// A snapshot's machine bytes: the count of writes (`u64`), then each
/// write's length (`u32`) and bytes.
pub(crate) struct Copy(pub(crate) Vec<Vec<u8>>);

impl Capture for Copy {
    fn write_to(&mut self, out: &mut dyn SnapshotWrite) -> Result<(), ConsensusLogError> {
        let count = u64::try_from(self.0.len()).map_err(|error| failed(&error))?;
        let mut bytes = count.to_be_bytes().to_vec();
        for write in &self.0 {
            let length = u32::try_from(write.len()).map_err(|error| failed(&error))?;
            bytes.extend_from_slice(&length.to_be_bytes());
            bytes.extend_from_slice(write);
        }
        out.write_all(&bytes).map_err(|error| failed(&error))
    }
}

/// The writes a snapshot's machine bytes hold; none when malformed.
fn parse(bytes: &[u8]) -> Option<Vec<Vec<u8>>> {
    let (count, mut rest) = bytes.split_first_chunk::<8>()?;
    let mut writes = Vec::new();
    for _ in 0..u64::from_be_bytes(*count) {
        let (length, after) = rest.split_first_chunk::<4>()?;
        let length = usize::try_from(u32::from_be_bytes(*length)).ok()?;
        let (write, after) = after.split_at_checked(length)?;
        writes.push(write.to_vec());
        rest = after;
    }
    rest.is_empty().then_some(writes)
}

impl ReplicatedMachine for Recorder {
    fn apply(&self, proposals: Vec<CommittedProposal>, done: Applied) {
        self.lock().writes.extend(
            proposals
                .iter()
                .map(|proposal| proposal.as_slice().to_vec()),
        );
        done(Ok(()));
    }

    fn promote(&self, done: Applied) {
        self.lock().serving = true;
        done(Ok(()));
    }

    fn demote(&self) {
        self.lock().serving = false;
    }

    fn snapshot(&self, done: Captured) -> bool {
        let held = self.lock();
        // A leader's writes may not be in the log yet.
        if held.serving {
            return false;
        }
        let copy = Copy(held.writes.clone());
        drop(held);
        done(Ok(Box::new(copy)));
        true
    }

    fn install(&self, mut snapshot: Box<dyn SnapshotSource>, done: Applied) {
        let mut bytes = Vec::new();
        let read = snapshot
            .read_to_end(&mut bytes)
            .map_err(|error| failed(&error));
        match read.and_then(|_| parse(&bytes).ok_or_else(|| failed(&"a malformed snapshot"))) {
            Ok(writes) => {
                let mut held = self.lock();
                held.writes = writes;
                held.installs = held.installs.saturating_add(1);
                drop(held);
                done(Ok(()));
            }
            Err(error) => done(Err(error)),
        }
    }
}
