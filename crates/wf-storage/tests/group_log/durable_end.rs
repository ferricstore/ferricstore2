//! What a backup asks of a running log (ADR-049): how far each segment is
//! durable, and its bytes up to there; and an open that hands the records
//! over a segment at a time.

use std::io::{self, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use wf_storage::log::{
    DirectoryStorage, GroupLog, GroupLogError, GroupLogLimits, SegmentStorage, SegmentWriter,
};

use super::{TestResult, directory, record, segment};

fn small() -> GroupLogLimits {
    GroupLogLimits {
        max_segment_bytes: 256,
        ..GroupLogLimits::default()
    }
}

fn append(log: &GroupLog, records: std::ops::Range<usize>) -> TestResult {
    for index in records {
        let sequence = log.append(record(index))?;
        log.wait_durable(sequence)?;
    }
    Ok(())
}

#[test]
fn the_durable_end_is_the_last_synced_block_not_the_space_after_it() -> TestResult {
    let directory = directory("durable-end")?;
    let path = directory.join("log");
    let (log, _) = GroupLog::open(&path, GroupLogLimits::default())?;
    assert_eq!(log.durable_end(), (0, 0));
    append(&log, 0..3)?;
    let (number, length) = log.durable_end();
    assert_eq!(number, 0);
    let on_disk = std::fs::metadata(segment(&path, 0)?)?.len();
    assert!(
        0 < length && length < on_disk,
        "{length} of {on_disk} bytes"
    );
    assert_eq!(log.durable_length(0)?, Some(length));

    // A copy of the bytes up to there is a whole log of its own.
    let copied = directory.join("copied");
    std::fs::create_dir(&copied)?;
    let bytes = log.read_range(0, 0, usize::try_from(length)?)?;
    std::fs::write(segment(&copied, 0)?, bytes)?;
    let (_, recovered) = GroupLog::open(&copied, GroupLogLimits::default())?;
    assert_eq!(recovered.records, (0..3).map(record).collect::<Vec<_>>());
    assert_eq!(recovered.truncated_bytes, 0);
    drop(log);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn an_earlier_segment_is_durable_whole_and_a_removed_one_is_none() -> TestResult {
    let directory = directory("durable-segments")?;
    let path = directory.join("log");
    let (log, _) = GroupLog::open(&path, small())?;
    append(&log, 0..20)?;
    let (current, length) = log.durable_end();
    assert!(current > 1, "the log holds {current} segments");
    assert_eq!(log.durable_length(current)?, Some(length));
    for earlier in 0..current {
        let whole = std::fs::read(segment(&path, earlier)?)?;
        assert_eq!(
            log.durable_length(earlier)?,
            Some(u64::try_from(whole.len())?)
        );
        assert_eq!(log.read_range(earlier, 0, whole.len())?, whole);
        let tail = whole.get(7..).ok_or("a short segment")?;
        assert_eq!(log.read_range(earlier, 7, tail.len())?, tail);
    }
    log.remove_before(current)?;
    assert_eq!(log.durable_length(0)?, None);
    assert_eq!(log.durable_length(current + 1)?, None);
    assert_eq!(
        log.read_range(0, 0, 1),
        Err(GroupLogError::Unavailable),
        "a removed segment was read"
    );
    drop(log);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn the_durable_end_goes_on_where_an_opened_log_ends() -> TestResult {
    let directory = directory("durable-reopen")?;
    let path = directory.join("log");
    let end = {
        let (log, _) = GroupLog::open(&path, small())?;
        append(&log, 0..20)?;
        log.durable_end()
    };
    let (log, _) = GroupLog::open(&path, small())?;
    assert_eq!(log.durable_end(), end);
    let next = log.rotate()?;
    assert_eq!(log.durable_end(), (next, 0));
    drop(log);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn an_open_hands_the_records_over_a_segment_at_a_time() -> TestResult {
    let directory = directory("replaying")?;
    let path = directory.join("log");
    {
        let (log, _) = GroupLog::open(&path, small())?;
        append(&log, 0..20)?;
    }
    let storage: Arc<dyn SegmentStorage> = Arc::new(DirectoryStorage::open(&path)?);
    let segments = storage.segments()?.len();
    let mut parts = Vec::new();
    let (log, replayed) = GroupLog::open_replaying(Arc::clone(&storage), small(), |records| {
        parts.push(records);
        Ok::<(), GroupLogError>(())
    })?;
    assert_eq!(parts.len(), segments);
    assert!(parts.iter().all(|part| part.len() < 20));
    assert_eq!(parts.concat(), (0..20).map(record).collect::<Vec<_>>());
    assert_eq!(replayed.records, 20);
    assert_eq!(replayed.segments.len(), segments);
    append(&log, 20..21)?;
    drop(log);

    // What the caller refuses ends the open with the caller's error.
    let refused = GroupLog::open_replaying(storage, small(), |_| Err(GroupLogError::TooLarge));
    assert_eq!(refused.err(), Some(GroupLogError::TooLarge));
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn read_into_distinguishes_missing_segments_from_other_io_errors() -> TestResult {
    let directory = directory("read-into")?;
    let path = directory.join("log");
    let (log, _) = GroupLog::open(&path, small())?;
    append(&log, 0..20)?;
    let (current, current_len) = log.durable_end();
    assert!(current > 1, "the log holds {current} segments");

    let mut buffer = Vec::new();
    for earlier in 0..current {
        let expected = std::fs::read(segment(&path, earlier)?)?;
        buffer.resize(expected.len(), 0);
        assert!(log.read_into(earlier, 0, &mut buffer)?);
        assert_eq!(buffer, expected);

        let tail = expected.get(7..).ok_or("a short segment")?;
        buffer.resize(tail.len(), 0);
        assert!(log.read_into(earlier, 7, &mut buffer)?);
        assert_eq!(buffer, tail);
    }

    buffer.resize(usize::try_from(current_len)?, 0);
    assert!(log.read_into(current, 0, &mut buffer)?);
    assert_eq!(
        buffer,
        log.read_range(current, 0, usize::try_from(current_len)?)?
    );

    // Reading past EOF of an existing segment reports Unavailable, not false.
    let mut oversized =
        vec![0_u8; usize::try_from(std::fs::metadata(segment(&path, 0)?)?.len())? + 1];
    assert_eq!(
        log.read_into(0, 0, &mut oversized),
        Err(GroupLogError::Unavailable)
    );

    // Removed or never-created segments return Ok(false).
    log.remove_before(current)?;
    let mut one = [0_u8; 1];
    assert!(!log.read_into(0, 0, &mut one)?);
    assert!(!log.read_into(current + 1, 0, &mut one)?);

    drop(log);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn open_replaying_records_streams_borrowed_records_and_handles_tails_and_errors() -> TestResult {
    let directory = directory("replaying-records")?;
    let path = directory.join("log");
    let storage: Arc<dyn SegmentStorage> = Arc::new(DirectoryStorage::open(&path)?);

    // Fresh empty log replays zero records and creates segment 0.
    let mut empty_seen = 0_usize;
    let (log, empty_replayed) =
        GroupLog::open_replaying_records(Arc::clone(&storage), small(), |_| {
            empty_seen += 1;
            Ok::<(), GroupLogError>(())
        })?;
    assert_eq!(empty_seen, 0);
    assert_eq!(empty_replayed.records, 0);
    assert_eq!(empty_replayed.segments, vec![0]);
    append(&log, 0..20)?;
    drop(log);

    // Append a torn tail to the last segment and verify it is cut before replay.
    let segments = storage.segments()?;
    let last_segment = segments.iter().copied().max().ok_or("no segments")?;
    let last_path = segment(&path, last_segment)?;
    std::fs::OpenOptions::new()
        .append(true)
        .open(&last_path)?
        .write_all(&[0x5A; 37])?;

    let mut replayed_records = Vec::new();
    let (log, replayed) =
        GroupLog::open_replaying_records(Arc::clone(&storage), small(), |bytes| {
            replayed_records.push(bytes.to_vec());
            Ok::<(), GroupLogError>(())
        })?;
    assert_eq!(replayed_records, (0..20).map(record).collect::<Vec<_>>());
    assert_eq!(replayed.records, 20);
    assert_eq!(replayed.truncated_bytes, 37);
    assert_eq!(replayed.segments.len(), segments.len());
    append(&log, 20..21)?;
    drop(log);

    // Caller error aborts open with the caller's error.
    let refused = GroupLog::open_replaying_records(Arc::clone(&storage), small(), |_| {
        Err(GroupLogError::TooLarge)
    });
    assert_eq!(refused.err(), Some(GroupLogError::TooLarge));

    // Damage in an earlier segment refuses to open without replaying that segment.
    let first_path = segment(&path, 0)?;
    let full = std::fs::metadata(&first_path)?.len();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&first_path)?
        .set_len(full - 1)?;
    let mut seen_on_corrupt = 0_usize;
    let corrupt = GroupLog::open_replaying_records(storage, small(), |_| {
        seen_on_corrupt += 1;
        Ok::<(), GroupLogError>(())
    });
    assert!(matches!(
        corrupt.err(),
        Some(GroupLogError::Corrupt { segment: 0, offset }) if offset > 0 && offset < full - 1
    ));
    assert_eq!(seen_on_corrupt, 0);

    std::fs::remove_dir_all(directory)?;
    Ok(())
}

struct CountingWriter {
    inner: Box<dyn SegmentWriter>,
    syncs: Arc<AtomicUsize>,
    fail_sync: Arc<AtomicBool>,
}

impl SegmentWriter for CountingWriter {
    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.inner.append(bytes)
    }
    fn sync(&mut self) -> io::Result<()> {
        self.syncs.fetch_add(1, Ordering::SeqCst);
        if self.fail_sync.load(Ordering::SeqCst) {
            return Err(io::Error::other("injected reopen sync failure"));
        }
        self.inner.sync()
    }
    fn seal(&mut self) -> io::Result<()> {
        self.inner.seal()
    }
}

struct CountingStorage {
    inner: DirectoryStorage,
    syncs: Arc<AtomicUsize>,
    fail_sync: Arc<AtomicBool>,
}

impl SegmentStorage for CountingStorage {
    fn segments(&self) -> io::Result<Vec<u64>> {
        self.inner.segments()
    }
    fn read(&self, segment: u64) -> io::Result<Vec<u8>> {
        self.inner.read(segment)
    }
    fn create(&self, segment: u64) -> io::Result<Box<dyn SegmentWriter>> {
        Ok(Box::new(CountingWriter {
            inner: self.inner.create(segment)?,
            syncs: Arc::clone(&self.syncs),
            fail_sync: Arc::clone(&self.fail_sync),
        }))
    }
    fn reopen(&self, segment: u64) -> io::Result<Box<dyn SegmentWriter>> {
        Ok(Box::new(CountingWriter {
            inner: self.inner.reopen(segment)?,
            syncs: Arc::clone(&self.syncs),
            fail_sync: Arc::clone(&self.fail_sync),
        }))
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
fn reopen_syncs_non_empty_untruncated_last_segment_before_advertising_durable_end() -> TestResult {
    let directory = directory("reopen-sync")?;
    let path = directory.join("log");
    {
        let (log, _) = GroupLog::open(&path, GroupLogLimits::default())?;
        append(&log, 0..3)?;
    }

    // Reopening a clean non-empty segment must sync before returning.
    let syncs = Arc::new(AtomicUsize::new(0));
    let fail_sync = Arc::new(AtomicBool::new(false));
    let storage: Arc<dyn SegmentStorage> = Arc::new(CountingStorage {
        inner: DirectoryStorage::open(&path)?,
        syncs: Arc::clone(&syncs),
        fail_sync: Arc::clone(&fail_sync),
    });
    let (log, recovered) = GroupLog::open_with(Arc::clone(&storage), GroupLogLimits::default())?;
    assert_eq!(recovered.truncated_bytes, 0);
    assert_eq!(syncs.load(Ordering::SeqCst), 1);
    drop(log);

    // Same guarantee for open_replaying_records.
    syncs.store(0, Ordering::SeqCst);
    let (log, _) =
        GroupLog::open_replaying_records(Arc::clone(&storage), GroupLogLimits::default(), |_| {
            Ok::<(), GroupLogError>(())
        })?;
    assert_eq!(syncs.load(Ordering::SeqCst), 1);
    drop(log);

    // A failing reopen sync refuses to open rather than publishing unsynced bytes.
    fail_sync.store(true, Ordering::SeqCst);
    let failed = GroupLog::open_with(Arc::clone(&storage), GroupLogLimits::default());
    assert_eq!(failed.err(), Some(GroupLogError::Uncertain));

    // Rotating to an empty segment and reopening needs no sync.
    fail_sync.store(false, Ordering::SeqCst);
    {
        let (log, _) = GroupLog::open(&path, GroupLogLimits::default())?;
        log.rotate()?;
    }
    syncs.store(0, Ordering::SeqCst);
    let (log, _) = GroupLog::open_with(storage, GroupLogLimits::default())?;
    assert_eq!(syncs.load(Ordering::SeqCst), 0);
    drop(log);

    std::fs::remove_dir_all(directory)?;
    Ok(())
}
