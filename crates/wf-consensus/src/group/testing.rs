//! What the group's in-crate tests share: a runtime, a fresh path for a
//! test's stores, a machine whose snapshots hold `captured`, and a snapshot
//! store in memory that never blocks.

use std::collections::BTreeMap;
use std::io::{self, Cursor, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::ThreadId;

use wf_ports::consensus::log::{
    Applied, Capture, Captured, CommittedProposal, ConsensusLogError, ReplicatedMachine,
    SnapshotSink, SnapshotSource, SnapshotStore, SnapshotWrite,
};

pub(super) type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

pub(super) fn runtime() -> TestResult<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?)
}

/// Paths handed out in this process: tests run as threads of one process,
/// and the clock alone repeats between them (it counts microseconds here).
static NEXT: AtomicU64 = AtomicU64::new(0);

/// A fresh path for one test's directories; the stores create them.
pub(super) struct Root(PathBuf);

impl Root {
    pub(super) fn new() -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos());
        let next = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "wf-group-tests-{}-{nanos}-{next}",
            std::process::id()
        ));
        Self(path)
    }

    pub(super) fn path(&self) -> &Path {
        &self.0
    }
}

/// Calls `check` with every run of `length` items drawn from `items`: the
/// inputs on which a test holds a rule to its proven twin (ADR-040). `run`
/// holds the run so far; callers pass an empty one.
pub(super) fn runs<T: Copy>(
    items: &[T],
    length: usize,
    run: &mut Vec<T>,
    check: &mut impl FnMut(&[T]),
) {
    if run.len() == length {
        check(run);
        return;
    }
    for &item in items {
        run.push(item);
        runs(items, length, run, check);
        run.pop();
    }
}

/// A machine whose snapshots hold `captured`.
pub(super) struct Machine;

struct Written;

impl Capture for Written {
    fn write_to(&mut self, out: &mut dyn SnapshotWrite) -> Result<(), ConsensusLogError> {
        out.write_all(b"captured")
            .map_err(|error| ConsensusLogError::new(error.to_string()))
    }
}

impl ReplicatedMachine for Machine {
    fn apply(&self, _proposals: Vec<CommittedProposal>, done: Applied) {
        done(Ok(()));
    }

    fn promote(&self, done: Applied) {
        done(Ok(()));
    }

    fn demote(&self) {}

    fn snapshot(&self, done: Captured) -> bool {
        done(Ok(Box::new(Written)));
        true
    }

    fn install(&self, _snapshot: Box<dyn SnapshotSource>, done: Applied) {
        done(Ok(()));
    }
}

/// Snapshots by id: their bytes and whether adopted.
type Files = Arc<Mutex<BTreeMap<u64, (Arc<Vec<u8>>, bool)>>>;

/// A snapshot store in memory that never blocks (ADR-041). A member does
/// its snapshot work for such a store on the task that asks, so this one
/// refuses a call, or a read or write of its snapshots, made on another
/// thread than the one that made it: one a blocking thread would make.
#[derive(Clone)]
pub(super) struct Nonblocking {
    thread: ThreadId,
    files: Files,
}

impl Nonblocking {
    /// A store whose work must be done on this thread.
    pub(super) fn new() -> Self {
        Self {
            thread: std::thread::current().id(),
            files: Files::default(),
        }
    }
}

/// Refuses work on any thread but `thread`.
fn on(thread: ThreadId) -> Result<(), ConsensusLogError> {
    if std::thread::current().id() == thread {
        Ok(())
    } else {
        Err(ConsensusLogError::new(
            "work for a store that never blocks ran on another thread".to_owned(),
        ))
    }
}

fn missing() -> ConsensusLogError {
    ConsensusLogError::new("no such test snapshot".to_owned())
}

struct Sink {
    thread: ThreadId,
    id: u64,
    bytes: Vec<u8>,
    files: Files,
}

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        on(self.thread).map_err(io::Error::other)?;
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
        on(self.thread)?;
        let length = u64::try_from(self.bytes.len())
            .map_err(|error| ConsensusLogError::new(error.to_string()))?;
        self.files
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(self.id, (Arc::new(self.bytes), false));
        Ok(length)
    }
}

struct Source {
    thread: ThreadId,
    bytes: Cursor<Vec<u8>>,
    length: u64,
}

impl Read for Source {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        on(self.thread).map_err(io::Error::other)?;
        self.bytes.read(buffer)
    }
}

impl SnapshotSource for Source {
    fn length(&self) -> u64 {
        self.length
    }
}

impl SnapshotStore for Nonblocking {
    fn blocks(&self) -> bool {
        false
    }

    fn create(&self, id: u64) -> Result<Box<dyn SnapshotSink>, ConsensusLogError> {
        on(self.thread)?;
        Ok(Box::new(Sink {
            thread: self.thread,
            id,
            bytes: Vec::new(),
            files: Arc::clone(&self.files),
        }))
    }

    fn adopt(&self, id: u64) -> Result<(), ConsensusLogError> {
        on(self.thread)?;
        let mut files = self.files.lock().unwrap_or_else(PoisonError::into_inner);
        files.get_mut(&id).ok_or_else(missing)?.1 = true;
        files.retain(|other, (_, adopted)| *other == id || (!*adopted && *other > id));
        Ok(())
    }

    fn newest(&self) -> Result<Option<u64>, ConsensusLogError> {
        on(self.thread)?;
        let files = self.files.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(files
            .iter()
            .filter(|(_, (_, adopted))| *adopted)
            .map(|(id, _)| *id)
            .next_back())
    }

    fn open(&self, id: u64) -> Result<Box<dyn SnapshotSource>, ConsensusLogError> {
        on(self.thread)?;
        let files = self.files.lock().unwrap_or_else(PoisonError::into_inner);
        let bytes = files.get(&id).ok_or_else(missing)?.0.as_ref().clone();
        let length = u64::try_from(bytes.len())
            .map_err(|error| ConsensusLogError::new(error.to_string()))?;
        Ok(Box::new(Source {
            thread: self.thread,
            bytes: Cursor::new(bytes),
            length,
        }))
    }

    fn close(&self) {}
}
