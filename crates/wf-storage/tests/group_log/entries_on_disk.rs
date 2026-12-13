//! The entry log's memory (ADR-024): it keeps the bytes of its newest
//! entries up to a window and reads older ones back from their segments,
//! so a member keeps the log since its last snapshot on disk, not in
//! memory; reopened, truncated and purged, every kept entry reads as it was
//! written.

use std::sync::mpsc;
use std::time::Duration;

use wf_storage::log::{EntryId, EntryLog, GroupLogLimits};

use super::{TestResult, directory};

/// Bytes of entry bytes kept in memory in these tests.
const WINDOW: usize = 64 * 1024;
const ENTRY_BYTES: usize = 4 * 1024;

fn id(term: u64, index: u64) -> EntryId {
    EntryId {
        term,
        node: 1,
        index,
    }
}

fn bytes(term: u64, index: u64) -> Vec<u8> {
    let mut bytes = format!("entry-{term}-{index}-").into_bytes();
    bytes.resize(ENTRY_BYTES, u8::try_from(index % 251).unwrap_or(0));
    bytes
}

/// Appends entries `range` in `term`, 16 at a time, waiting for each
/// batch's completion.
fn append(log: &EntryLog, term: u64, range: std::ops::Range<u64>) -> TestResult {
    let indexes: Vec<u64> = range.collect();
    for chunk in indexes.chunks(16) {
        let (sender, durable) = mpsc::channel();
        let entries = chunk
            .iter()
            .map(|index| (id(term, *index), bytes(term, *index).into()))
            .collect();
        log.append(
            entries,
            Box::new(move |outcome| {
                let _sent = sender.send(outcome);
            }),
        )?;
        durable.recv_timeout(Duration::from_secs(10))??;
    }
    Ok(())
}

/// Checks that `log` holds entries `range` of `term`, every one as written.
fn holds(log: &EntryLog, term: u64, range: std::ops::Range<u64>) -> TestResult {
    let read = log.entries(range.clone())?;
    assert_eq!(read.len(), range.clone().count(), "entries {range:?}");
    for ((read_id, read_bytes), index) in read.into_iter().zip(range) {
        assert_eq!(read_id, id(term, index));
        assert!(*read_bytes == *bytes(term, index), "entry {index}");
    }
    Ok(())
}

fn limits() -> GroupLogLimits {
    GroupLogLimits {
        max_segment_bytes: 256 * 1024,
        ..GroupLogLimits::default()
    }
}

#[test]
fn only_the_newest_entries_stay_in_memory_and_the_rest_read_from_disk() -> TestResult {
    let path = directory("entries-on-disk")?.join("log");
    {
        let log = EntryLog::open_keeping(&path, limits(), WINDOW)?;
        append(&log, 1, 1..513)?;
        assert!(
            log.memory_bytes() <= WINDOW + ENTRY_BYTES,
            "{} bytes of 2 MiB of entries kept in memory",
            log.memory_bytes()
        );
        holds(&log, 1, 1..513)?;
        holds(&log, 1, 200..210)?;
    }
    let log = EntryLog::open_keeping(&path, limits(), WINDOW)?;
    assert!(
        log.memory_bytes() <= WINDOW + ENTRY_BYTES,
        "reopened: {}",
        log.memory_bytes()
    );
    holds(&log, 1, 1..513)?;
    Ok(())
}

#[test]
fn entries_read_from_disk_follow_truncations_and_purges() -> TestResult {
    let path = directory("entries-on-disk-cut")?.join("log");
    let log = EntryLog::open_keeping(&path, limits(), WINDOW)?;
    append(&log, 1, 1..401)?;
    // A new leader's entries replace a suffix already read from disk.
    log.truncate_after(Some(300))?;
    append(&log, 2, 301..341)?;
    holds(&log, 1, 1..301)?;
    holds(&log, 2, 301..341)?;
    log.purge(id(1, 100))?;
    assert_eq!(log.entries(1..101)?.len(), 0, "purged");
    holds(&log, 1, 101..301)?;
    drop(log);
    let log = EntryLog::open_keeping(&path, limits(), WINDOW)?;
    holds(&log, 1, 101..301)?;
    holds(&log, 2, 301..341)?;
    Ok(())
}

/// A forming leader appends its first entry, then saves its vote: what it
/// wrote between entries does not keep the older entries in memory.
#[test]
fn a_vote_saved_after_an_entry_leaves_the_entries_before_it_to_disk() -> TestResult {
    let path = directory("entries-on-disk-vote")?.join("log");
    let log = EntryLog::open_keeping(&path, limits(), WINDOW)?;
    append(&log, 1, 1..2)?;
    log.save_vote(b"vote")?;
    append(&log, 1, 2..513)?;
    assert!(
        log.memory_bytes() <= WINDOW + ENTRY_BYTES,
        "{} bytes of 2 MiB of entries kept in memory",
        log.memory_bytes()
    );
    holds(&log, 1, 1..513)?;
    Ok(())
}
