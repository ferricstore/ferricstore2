//! Opening a log takes the memory of its blocks, not of its segments
//! (ADR-054): a segment is read a piece at a time, wherever its blocks and
//! its torn tail end, and an entry log opens within its window.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use wf_storage::log::{
    DirectoryStorage, EntryId, EntryLog, GroupLog, GroupLogError, GroupLogLimits, SegmentStorage,
    SegmentWriter,
};

use super::{TestResult, directory, segment};

/// The most bytes one read of these tests may ask for: many blocks, and a
/// small part of a segment.
const PIECE: usize = 2 * 1024 * 1024;
const RECORD_BYTES: usize = 300 * 1024;

/// A log's directory whose segments are never read whole.
struct InPieces {
    inner: DirectoryStorage,
    largest: AtomicUsize,
}

impl InPieces {
    fn open(path: &Path) -> TestResult<Arc<Self>> {
        Ok(Arc::new(Self {
            inner: DirectoryStorage::open(path)?,
            largest: AtomicUsize::new(0),
        }))
    }
}

impl SegmentStorage for InPieces {
    fn segments(&self) -> io::Result<Vec<u64>> {
        self.inner.segments()
    }
    fn read(&self, _segment: u64) -> io::Result<Vec<u8>> {
        Err(io::Error::other("a whole segment was asked for"))
    }
    fn read_at(&self, segment: u64, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        self.largest.fetch_max(length, Ordering::SeqCst);
        self.inner.read_at(segment, offset, length)
    }
    fn length(&self, segment: u64) -> io::Result<u64> {
        self.inner.length(segment)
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

fn limits() -> GroupLogLimits {
    GroupLogLimits {
        max_segment_bytes: 8 * 1024 * 1024,
        ..GroupLogLimits::default()
    }
}

/// Record `index`, whose bytes name it.
fn record(index: usize) -> Vec<u8> {
    let mut bytes = format!("record-{index}-").into_bytes();
    bytes.resize(RECORD_BYTES + index, u8::try_from(index % 251).unwrap_or(0));
    bytes
}

/// Writes records `0..count`, each a block of its own.
fn write(path: &Path, count: usize) -> TestResult {
    let (log, _) = GroupLog::open(path, limits())?;
    for index in 0..count {
        let sequence = log.append(record(index))?;
        log.wait_durable(sequence)?;
    }
    Ok(())
}

/// The records a log at `path` hands over as it opens, in pieces.
fn replayed(path: &Path) -> Result<(usize, u64), GroupLogError> {
    let storage = InPieces::open(path).map_err(|_| GroupLogError::Unavailable)?;
    let mut next = 0;
    let (_log, found) = GroupLog::open_replaying_records(
        Arc::clone(&storage) as Arc<dyn SegmentStorage>,
        limits(),
        |bytes| {
            assert!(bytes == record(next), "record {next} reads back changed");
            next += 1;
            Ok::<(), GroupLogError>(())
        },
    )?;
    assert_eq!(found.records, next);
    let largest = storage.largest.load(Ordering::SeqCst);
    assert!(largest <= PIECE, "{largest} bytes were read at once");
    Ok((next, found.truncated_bytes))
}

#[test]
fn a_log_of_segments_is_opened_in_pieces() -> TestResult {
    let directory = directory("pieces")?;
    let path = directory.join("log");
    write(&path, 80)?;
    assert!(DirectoryStorage::open(&path)?.segments()?.len() >= 3);
    assert_eq!(replayed(&path)?, (80, 0));
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

/// A log of twenty records in one segment, damaged by `change`, which is
/// given where the record `at` starts.
fn damaged(tag: &str, at: usize, change: impl FnOnce(&mut Vec<u8>, usize)) -> TestResult<PathBuf> {
    let directory = directory(tag)?;
    let path = directory.join("log");
    write(&path, 20)?;
    let file = segment(&path, 0)?;
    let mut bytes = std::fs::read(&file)?;
    // A block is a 32-byte header, and each record's length before it.
    let start = (0..at).map(|index| 36 + record(index).len()).sum();
    change(&mut bytes, start);
    std::fs::write(&file, bytes)?;
    Ok(directory)
}

#[test]
fn damage_before_a_later_write_is_found_however_far_behind_it_that_write_is() -> TestResult {
    let mut place = 0;
    let directory = damaged("far", 3, |bytes, start| {
        // Every record from the third to the last but one.
        let end = bytes.len() - 36 - record(19).len();
        bytes[start..end].fill(0xA5);
        place = start;
    })?;
    let offset = u64::try_from(place)?;
    assert_eq!(
        replayed(&directory.join("log")),
        Err(GroupLogError::Corrupt { segment: 0, offset })
    );
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn a_torn_tail_longer_than_a_piece_is_cut_and_what_looks_like_a_block_in_it_with_it() -> TestResult
{
    let mut torn = 0;
    let directory = damaged("tail", 3, |bytes, start| {
        torn = bytes.len() - start;
        bytes[start..].fill(0);
        // Starts of blocks across the tail: one that asks for more than is
        // there, and one that is only a name.
        for at in [start + 9, start + 1024 * 1024 - 2, start + 1024 * 1024 + 70] {
            bytes[at..at + 4].copy_from_slice(b"FWGL");
        }
        bytes[start + 13] = 3;
        bytes[start + 17..start + 21].copy_from_slice(&40_000_000_u32.to_be_bytes());
    })?;
    let path = directory.join("log");
    assert_eq!(replayed(&path)?, (3, u64::try_from(torn)?));
    // Cut, so the next open finds nothing to cut.
    assert_eq!(replayed(&path)?, (3, 0));
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn an_entry_log_opens_in_pieces_and_keeps_only_its_window() -> TestResult {
    let directory = directory("entries-pieces")?;
    let path = directory.join("entries");
    let id = |index| EntryId {
        term: 1,
        node: 1,
        index,
    };
    {
        let log = EntryLog::open(&path, limits())?;
        for index in 1..=60_u64 {
            let (sender, durable) = mpsc::channel();
            let entry = record(usize::try_from(index)?);
            log.append(
                vec![(id(index), entry.into())],
                Box::new(move |outcome| {
                    let _sent = sender.send(outcome);
                }),
            )?;
            durable.recv_timeout(Duration::from_secs(10))??;
        }
        // A purge is not waited for; the vote written after it is.
        log.purge(id(4))?;
        log.save_vote(b"a vote")?;
        log.close();
    }
    let window = 1024 * 1024;
    let storage = InPieces::open(&path)?;
    let log = EntryLog::open_with(
        Arc::clone(&storage) as Arc<dyn SegmentStorage>,
        limits(),
        window,
    )?;
    let largest = storage.largest.load(Ordering::SeqCst);
    assert!(largest <= PIECE, "{largest} bytes were read at once");
    assert!(log.memory_bytes() <= window);
    assert_eq!(log.vote(), Some(b"a vote".to_vec()));
    assert_eq!(log.bounds(), (Some(id(4)), Some(id(60))));
    for index in 5..=60 {
        let read = log.entries(index..index + 1)?;
        let [(found, bytes)] = read.as_slice() else {
            return Err(format!("entry {index} is not there").into());
        };
        assert_eq!(*found, id(index));
        assert!(**bytes == *record(usize::try_from(index)?), "entry {index}");
    }
    log.close();
    std::fs::remove_dir_all(directory)?;
    Ok(())
}
