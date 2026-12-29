//! The simulated snapshot store (ADR-041): a member's snapshots in memory,
//! kept to the port's contract as the file store keeps it. A snapshot is
//! written into a sink and finished (kept, not yet adopted); adopting one
//! keeps it, drops every other adopted one and the finished ones before
//! it. Its work never blocks, so the member does it on the task that asks.
//! A crash keeps the adopted snapshot, which the file store's synced rename
//! keeps, and drops the finished ones, which the file store removes as it
//! opens; a wipe keeps nothing. Each start writes through its own handle.
//! Closing it refuses creating, finishing and adopting, and reading goes on;
//! a crash fences it, and it then reads nothing either, as its process is
//! gone though its tasks wind down.

use std::collections::BTreeMap;
use std::io::{self, Cursor, Read, Write};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use wf_ports::consensus::log::{
    ConsensusLogError, SnapshotSink, SnapshotSource, SnapshotStore, SnapshotWrite,
};

use super::TestResult;
use super::space::Space;

#[derive(Default)]
struct State {
    /// The start whose handle may change the store.
    start: u64,
    closed: bool,
    adopted: BTreeMap<u64, Arc<Vec<u8>>>,
    finished: BTreeMap<u64, Arc<Vec<u8>>>,
    /// The room on the disk, which the member's log takes some of too.
    space: Space,
}

impl State {
    /// Tells the room what the snapshots hold now.
    fn measured(&self) {
        let length = |bytes: &Arc<Vec<u8>>| u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        let all = self.adopted.values().chain(self.finished.values());
        let newest = self.adopted.values().next_back().map_or(0, length);
        self.space.snapshots(all.map(length).sum(), newest);
    }
}

/// One member's snapshots; clones share them.
#[derive(Clone, Default)]
pub(crate) struct Shelf {
    state: Arc<Mutex<State>>,
}

fn refused() -> ConsensusLogError {
    ConsensusLogError::new("the simulated snapshot store is closed to this start".to_owned())
}

fn missing() -> ConsensusLogError {
    ConsensusLogError::new("no such simulated snapshot".to_owned())
}

fn too_long(error: &dyn std::fmt::Display) -> ConsensusLogError {
    ConsensusLogError::new(error.to_string())
}

impl Shelf {
    /// One on the disk with this room.
    pub(crate) fn on(space: Space) -> Self {
        let state = State {
            space,
            ..State::default()
        };
        Self {
            state: Arc::new(Mutex::new(state)),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The store, if start `start` may change it.
    fn changing(&self, start: u64) -> Result<MutexGuard<'_, State>, ConsensusLogError> {
        let state = self.lock();
        if state.start != start || state.closed {
            return Err(refused());
        }
        Ok(state)
    }

    /// The store, if start `start` did not crash: a crashed one reads
    /// nothing.
    fn reading(&self, start: u64) -> Result<MutexGuard<'_, State>, ConsensusLogError> {
        let state = self.lock();
        if state.start != start {
            return Err(refused());
        }
        Ok(state)
    }

    /// The handle the member's current start keeps its snapshots through.
    pub(crate) fn open(&self) -> Snapshots {
        Snapshots {
            shelf: self.clone(),
            start: self.lock().start,
        }
    }

    /// The member crashed: its adopted snapshot stays, the finished ones go.
    pub(crate) fn crash(&self) {
        let mut state = self.lock();
        state.finished.clear();
        Self::restart(&mut state);
    }

    /// The member's disk was lost: nothing stays.
    pub(crate) fn wipe(&self) {
        let mut state = self.lock();
        state.finished.clear();
        state.adopted.clear();
        Self::restart(&mut state);
    }

    fn restart(state: &mut State) {
        state.measured();
        state.start = state.start.saturating_add(1);
        state.closed = false;
    }
}

/// A start's handle on its member's snapshots.
pub(crate) struct Snapshots {
    shelf: Shelf,
    start: u64,
}

struct Sink {
    shelf: Shelf,
    start: u64,
    id: u64,
    bytes: Vec<u8>,
}

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// Keeps no parts: they are written in place.
impl SnapshotWrite for Sink {}

impl SnapshotSink for Sink {
    fn finish(self: Box<Self>) -> Result<u64, ConsensusLogError> {
        let Sink {
            shelf,
            start,
            id,
            bytes,
        } = *self;
        let length = u64::try_from(bytes.len()).map_err(|error| too_long(&error))?;
        let mut state = shelf.changing(start)?;
        state.space.snapshot(length)?;
        state.finished.insert(id, Arc::new(bytes));
        state.measured();
        Ok(length)
    }
}

/// A snapshot's bytes, read from its start.
struct Source {
    bytes: Cursor<Vec<u8>>,
    length: u64,
}

impl Read for Source {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.bytes.read(buffer)
    }
}

impl SnapshotSource for Source {
    fn length(&self) -> u64 {
        self.length
    }
}

impl SnapshotStore for Snapshots {
    fn blocks(&self) -> bool {
        false
    }

    fn create(&self, id: u64) -> Result<Box<dyn SnapshotSink>, ConsensusLogError> {
        drop(self.shelf.changing(self.start)?);
        Ok(Box::new(Sink {
            shelf: self.shelf.clone(),
            start: self.start,
            id,
            bytes: Vec::new(),
        }))
    }

    fn adopt(&self, id: u64) -> Result<(), ConsensusLogError> {
        let mut state = self.shelf.changing(self.start)?;
        let State {
            adopted, finished, ..
        } = &mut *state;
        // A finished write of `id` replaces an adopted one, as its rename
        // does in the file store.
        let kept = match finished.remove(&id) {
            Some(bytes) => bytes,
            None => adopted.get(&id).cloned().ok_or_else(missing)?,
        };
        adopted.clear();
        adopted.insert(id, kept);
        finished.retain(|other, _| *other > id);
        state.measured();
        Ok(())
    }

    fn newest(&self) -> Result<Option<u64>, ConsensusLogError> {
        let state = self.shelf.reading(self.start)?;
        Ok(state.adopted.keys().next_back().copied())
    }

    fn open(&self, id: u64) -> Result<Box<dyn SnapshotSource>, ConsensusLogError> {
        let state = self.shelf.reading(self.start)?;
        let bytes = state
            .adopted
            .get(&id)
            .or_else(|| state.finished.get(&id))
            .ok_or_else(missing)?;
        let length = u64::try_from(bytes.len()).map_err(|error| too_long(&error))?;
        Ok(Box::new(Source {
            bytes: Cursor::new(bytes.as_ref().clone()),
            length,
        }))
    }

    fn close(&self) {
        let mut state = self.shelf.lock();
        if state.start == self.start {
            state.closed = true;
        }
    }
}

/// A crashed start reads no snapshot a later start kept: its process is
/// gone, though its tasks wind down in the simulation.
#[test]
fn a_crashed_start_reads_no_snapshot() -> TestResult {
    let shelf = Shelf::default();
    let crashed = shelf.open();
    shelf.crash();
    let later = shelf.open();
    let mut sink = later.create(5)?;
    sink.write_all(b"kept")?;
    sink.finish()?;
    later.adopt(5)?;
    assert!(crashed.newest().is_err());
    assert!(crashed.open(5).is_err());
    assert_eq!(later.newest()?, Some(5));
    Ok(())
}
