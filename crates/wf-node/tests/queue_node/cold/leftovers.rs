//! Cold files no snapshot names are gone before the log is read (ADR-054):
//! replay writes what was in them again, so a disk that held both was full,
//! and a node that did not open left one more set there each time.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use wf_node::composition::{QueueNode, QueueNodeConfig};
use wf_storage::log::{DirectoryStorage, SegmentStorage, SegmentWriter};

use super::stub_files::settle;
use super::{TestResult, assert_finished, cold_files, directory, finish, open};

/// Notes whether a file is there when the log is first looked at.
struct Watching {
    inner: DirectoryStorage,
    leftover: PathBuf,
    was_there: Arc<AtomicBool>,
}

impl SegmentStorage for Watching {
    fn segments(&self) -> io::Result<Vec<u64>> {
        self.was_there
            .fetch_or(self.leftover.exists(), Ordering::SeqCst);
        self.inner.segments()
    }
    fn read(&self, segment: u64) -> io::Result<Vec<u8>> {
        self.inner.read(segment)
    }
    fn create(&self, segment: u64) -> io::Result<Box<dyn SegmentWriter>> {
        self.inner.create(segment)
    }
    fn reopen(&self, segment: u64) -> io::Result<Box<dyn SegmentWriter>> {
        self.inner.reopen(segment)
    }
    fn truncate(&self, segment: u64, length: u64) -> io::Result<()> {
        self.inner.truncate(segment, length)
    }
    fn remove(&self, segment: u64) -> io::Result<()> {
        self.inner.remove(segment)
    }
    fn exclusive(&self) -> io::Result<Box<dyn Send>> {
        self.inner.exclusive()
    }
}

#[test]
fn files_no_snapshot_names_are_gone_before_the_log_is_read() -> TestResult {
    let path = directory("cold-leftovers")?;
    let (ids, named) = {
        let node = open(&path, 4)?;
        let ids = finish(&node, "f", 3)?;
        // On disk, so the snapshot names the files they are in.
        settle(&node, &ids)?;
        node.snapshot()?;
        (ids, cold_files(&path)?)
    };
    let leftover = path.join("cold/00000000000000000999.cold");
    std::fs::write(&leftover, [7; 100])?;
    let was_there = Arc::new(AtomicBool::new(false));
    let log = Arc::new(Watching {
        inner: DirectoryStorage::open(&path.join("log"))?,
        leftover,
        was_there: Arc::clone(&was_there),
    });
    let config = QueueNodeConfig {
        shards: 4,
        ..QueueNodeConfig::default()
    };
    let node = QueueNode::open_with_log(&path, config, log)?;
    assert!(!was_there.load(Ordering::SeqCst), "it took room till then");
    for file in &named {
        assert!(cold_files(&path)?.contains(file), "{file} is named");
    }
    assert_finished(&node, &ids)?;
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}
