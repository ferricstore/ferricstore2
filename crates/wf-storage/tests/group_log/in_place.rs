//! A big record goes to its segment from where it is, not copied into one
//! buffer with the rest of its write (ADR-032): the storage gets it as an
//! append of its own, and it reads back as appended, in its place among
//! short records, its block found where the log says it is. Short records
//! still go in one append a write. A write torn in any of its pieces, a big
//! record's included, is cut at the reopen: its block's checksum covers them
//! all.

use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use wf_storage::log::{DirectoryStorage, GroupLog, GroupLogLimits, SegmentStorage, SegmentWriter};

use super::{TestResult, directory, record};

const BIG: usize = 1024 * 1024;

/// The length of every append, in order.
type Appends = Arc<Mutex<Vec<usize>>>;

/// A countdown of appends: the one that takes it from 1 to 0 writes half its
/// bytes and fails, a torn write; 0 never tears.
type Tear = Arc<AtomicUsize>;

struct Recording {
    inner: DirectoryStorage,
    appends: Appends,
    tear: Tear,
}

struct RecordingWriter {
    inner: Box<dyn SegmentWriter>,
    appends: Appends,
    tear: Tear,
}

impl Recording {
    fn wrap(&self, inner: Box<dyn SegmentWriter>) -> Box<dyn SegmentWriter> {
        Box::new(RecordingWriter {
            inner,
            appends: Arc::clone(&self.appends),
            tear: Arc::clone(&self.tear),
        })
    }
}

impl SegmentStorage for Recording {
    fn segments(&self) -> io::Result<Vec<u64>> {
        self.inner.segments()
    }
    fn read(&self, segment: u64) -> io::Result<Vec<u8>> {
        self.inner.read(segment)
    }
    fn create(&self, segment: u64) -> io::Result<Box<dyn SegmentWriter>> {
        Ok(self.wrap(self.inner.create(segment)?))
    }
    fn reopen(&self, segment: u64) -> io::Result<Box<dyn SegmentWriter>> {
        Ok(self.wrap(self.inner.reopen(segment)?))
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

impl SegmentWriter for RecordingWriter {
    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.appends
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(bytes.len());
        let torn = self
            .tear
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok_and(|before| before == 1);
        if torn {
            self.inner
                .append(bytes.get(..bytes.len() / 2).unwrap_or_default())?;
            return Err(io::Error::other("torn write"));
        }
        self.inner.append(bytes)
    }
    fn sync(&mut self) -> io::Result<()> {
        self.inner.sync()
    }
    fn seal(&mut self) -> io::Result<()> {
        self.inner.seal()
    }
}

fn open_recording(path: &Path, limits: GroupLogLimits) -> TestResult<(GroupLog, Appends, Tear)> {
    let (appends, tear) = (Appends::default(), Tear::default());
    let storage = Recording {
        inner: DirectoryStorage::open(path)?,
        appends: Arc::clone(&appends),
        tear: Arc::clone(&tear),
    };
    Ok((
        GroupLog::open_with(Arc::new(storage), limits)?.0,
        appends,
        tear,
    ))
}

fn taken(appends: &Appends) -> Vec<usize> {
    std::mem::take(&mut *appends.lock().unwrap_or_else(PoisonError::into_inner))
}

fn big(fill: u8) -> Vec<u8> {
    vec![fill; BIG]
}

#[test]
fn a_big_record_reaches_its_segment_as_an_append_of_its_own() -> TestResult {
    let directory = directory("in-place")?;
    let path = directory.join("log");
    let batch = vec![record(1), big(7), record(2)];
    {
        let (log, appends, _tear) = open_recording(&path, GroupLogLimits::default())?;
        taken(&appends);
        let sequence = log.append_batch(batch.clone())?;
        log.wait_durable(sequence)?;
        let lengths = taken(&appends);
        assert!(lengths.contains(&BIG), "appends of {lengths:?} bytes");
        assert!(lengths.iter().all(|length| *length <= BIG), "{lengths:?}");
    }
    let (_log, recovered) = GroupLog::open(&path, GroupLogLimits::default())?;
    assert_eq!(recovered.records, batch);
    assert_eq!(recovered.truncated_bytes, 0);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn short_records_still_go_in_one_append_a_write() -> TestResult {
    let directory = directory("in-place-short")?;
    let path = directory.join("log");
    let batch: Vec<Vec<u8>> = (0..100).map(record).collect();
    {
        let (log, appends, _tear) = open_recording(&path, GroupLogLimits::default())?;
        taken(&appends);
        let sequence = log.append_batch(batch.clone())?;
        log.wait_durable(sequence)?;
        assert_eq!(taken(&appends).len(), 1);
    }
    let (_log, recovered) = GroupLog::open(&path, GroupLogLimits::default())?;
    assert_eq!(recovered.records, batch);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn big_records_across_blocks_read_back_where_the_log_says() -> TestResult {
    let directory = directory("in-place-blocks")?;
    let path = directory.join("log");
    // Two batches that do not fit one block: one write, two blocks.
    let limits = GroupLogLimits {
        max_record_bytes: 2 * BIG,
        max_block_bytes: 3 * BIG,
        ..GroupLogLimits::default()
    };
    let first = vec![record(1), big(1), record(2), big(2)];
    let second = vec![big(3), record(3)];
    let (log, _appends, _tear) = open_recording(&path, limits)?;
    log.track_positions();
    let (one, two) = (
        log.append_batch(first.clone())?,
        log.append_batch(second.clone())?,
    );
    log.wait_durable(two)?;
    for (sequence, batch) in [(one, &first), (two, &second)] {
        let place = log.position(sequence).ok_or("no position")?;
        let block = log.read_block(place.segment, place.offset)?;
        let index = usize::try_from(place.index)?;
        let end = index.checked_add(batch.len()).ok_or("too many records")?;
        assert_eq!(block.get(index..end), Some(batch.as_slice()));
    }
    drop(log);
    let (_log, recovered) = GroupLog::open(&path, limits)?;
    assert_eq!(recovered.records, [first, second].concat());
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn a_write_torn_in_any_piece_is_cut_and_the_records_before_it_stay() -> TestResult {
    // The second write's pieces: the buffer up to its big record, the big
    // record itself, and the buffer after it. Each is torn in turn.
    for torn in 1..=3 {
        let directory = directory("in-place-torn")?;
        let path = directory.join("log");
        let durable = vec![record(1), big(1)];
        {
            let (log, appends, tear) = open_recording(&path, GroupLogLimits::default())?;
            let sequence = log.append_batch(durable.clone())?;
            log.wait_durable(sequence)?;
            taken(&appends);
            tear.store(torn, Ordering::SeqCst);
            let sequence = log.append_batch(vec![record(2), big(2), record(3)])?;
            assert!(
                log.wait_durable(sequence).is_err(),
                "piece {torn} torn, yet durable"
            );
            assert_eq!(
                taken(&appends).len(),
                torn,
                "the write stopped at its torn piece"
            );
        }
        let (_log, recovered) = GroupLog::open(&path, GroupLogLimits::default())?;
        assert_eq!(recovered.records, durable, "piece {torn} torn");
        std::fs::remove_dir_all(directory)?;
    }
    Ok(())
}

#[test]
fn the_file_writer_writes_a_write_s_pieces_at_once_and_they_read_back() -> TestResult {
    let directory = directory("in-place-vectored")?;
    let path = directory.join("log");
    let limits = GroupLogLimits {
        max_record_bytes: 2 * BIG,
        max_block_bytes: 3 * BIG,
        ..GroupLogLimits::default()
    };
    let first = vec![record(1), big(1), record(2), big(2)];
    let second = vec![big(3), record(3)];
    let third = vec![record(4)];
    {
        let (log, _) = GroupLog::open(&path, limits)?;
        log.track_positions();
        let sequences = [
            log.append_batch(first.clone())?,
            log.append_batch(second.clone())?,
            log.append_batch(third.clone())?,
        ];
        log.wait_durable(sequences[2])?;
        for (sequence, batch) in sequences.iter().zip([&first, &second, &third]) {
            let place = log.position(*sequence).ok_or("no position")?;
            let block = log.read_block(place.segment, place.offset)?;
            let index = usize::try_from(place.index)?;
            let end = index.checked_add(batch.len()).ok_or("too many records")?;
            assert_eq!(block.get(index..end), Some(batch.as_slice()));
        }
    }
    let (_log, recovered) = GroupLog::open(&path, limits)?;
    assert_eq!(recovered.records, [first, second, third].concat());
    assert_eq!(recovered.truncated_bytes, 0);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}
