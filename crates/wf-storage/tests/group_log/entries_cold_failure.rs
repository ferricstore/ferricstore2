//! A cold read that fails is an error, never a short answer (ADR-024): an
//! entry older than the window is read back from its block, and a block that
//! cannot be read (damaged bytes, a segment cut short) fails the read that
//! needs it, with the entries before it. A range past the last entry, one
//! cut by the byte budget, and entries read from memory are no failure.

use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::mpsc;
use std::time::Duration;

use wf_storage::log::{EntryBytes, EntryId, EntryLog, GroupLogLimits, ReadFailed};

use super::{TestResult, directory, segment};

/// Bytes of entry bytes kept in memory: the newest two entries.
const WINDOW: usize = 200;
const ENTRY_BYTES: usize = 100;
/// Entries 1 to 6 are read from disk, 7 and 8 from memory.
const LAST: u64 = 8;

fn id(index: u64) -> EntryId {
    EntryId {
        term: 1,
        node: 1,
        index,
    }
}

/// Entry `index`'s bytes: a mark naming it, then filler.
fn bytes(index: u64) -> EntryBytes {
    let mut bytes = format!("cold-{index:02}-").into_bytes();
    bytes.resize(ENTRY_BYTES, b'.');
    EntryBytes::from_vec(bytes)
}

/// A log of entries 1 to [`LAST`], each in a block of its own.
fn cold_log(tag: &str) -> TestResult<(std::path::PathBuf, EntryLog)> {
    let directory = directory(tag)?;
    let log = EntryLog::open_keeping(&directory.join("log"), GroupLogLimits::default(), WINDOW)?;
    for index in 1..=LAST {
        let (sender, durable) = mpsc::channel();
        log.append(
            vec![(id(index), bytes(index))],
            Box::new(move |outcome| {
                let _sent = sender.send(outcome);
            }),
        )?;
        durable.recv_timeout(Duration::from_secs(10))??;
    }
    assert!(log.memory_bytes() <= WINDOW, "entries 1 to 6 are on disk");
    Ok((directory, log))
}

/// How a block is damaged.
enum Damage {
    /// A byte of the entry's bytes changes: the block's checksum fails.
    Flip,
    /// The segment ends where the entry's block does: the block, and every
    /// one after it, is short.
    Cut,
}

/// Damages the block of entry `index` of the log in `directory`, which the
/// log has not read back yet.
fn damage(directory: &Path, index: u64, how: &Damage) -> TestResult {
    let file = segment(&directory.join("log"), 0)?;
    let mark = format!("cold-{index:02}-").into_bytes();
    let at = std::fs::read(&file)?
        .windows(mark.len())
        .position(|window| window == mark)
        .ok_or("the entry is not in the segment")?;
    let mut file = OpenOptions::new().write(true).open(file)?;
    match how {
        Damage::Flip => {
            file.seek(SeekFrom::Start(u64::try_from(at)?))?;
            file.write_all(b"X")?;
        }
        Damage::Cut => file.set_len(u64::try_from(at)?)?,
    }
    file.sync_all()?;
    Ok(())
}

/// What a read answered: the indexes of its entries, and the failure's
/// description if it failed (its entries are those before the failure).
fn answer(read: &Result<Vec<(EntryId, EntryBytes)>, ReadFailed>) -> (Vec<u64>, Option<String>) {
    let indexes =
        |entries: &[(EntryId, EntryBytes)]| entries.iter().map(|(id, _)| id.index).collect();
    match read {
        Ok(entries) => (indexes(entries), None),
        Err(failed) => (indexes(&failed.prefix), Some(failed.to_string())),
    }
}

/// The failure of a read of `range` of `log`, the three ways to read.
fn failures(log: &EntryLog, range: std::ops::Range<u64>) -> Vec<(Vec<u64>, Option<String>)> {
    let stub = EntryBytes::from_slice(b"cold-");
    vec![
        answer(&log.entries(range.clone())),
        answer(&log.entries_budgeted(range.clone(), usize::MAX)),
        // Entries of another node than the stub's are read as they are.
        answer(&log.entries_substituting(range, 2, &stub)),
    ]
}

/// The answer each way to read gives: the entries before entry `index`,
/// and a failure naming it.
fn failed_at(index: u64) -> Vec<(Vec<u64>, bool)> {
    vec![((1..index).collect(), true); 3]
}

fn shape(answers: &[(Vec<u64>, Option<String>)]) -> Vec<(Vec<u64>, bool)> {
    answers
        .iter()
        .map(|(indexes, failure)| (indexes.clone(), failure.is_some()))
        .collect()
}

#[test]
fn a_damaged_block_in_the_middle_fails_the_read_with_the_entries_before_it() -> TestResult {
    let (directory, log) = cold_log("cold-middle")?;
    damage(&directory, 4, &Damage::Flip)?;
    let answers = failures(&log, 1..7);
    assert_eq!(shape(&answers), failed_at(4));
    for (_, failure) in &answers {
        assert!(
            failure
                .as_deref()
                .is_some_and(|text| text.contains("entry 4")),
            "the failure names the entry: {failure:?}"
        );
    }
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn a_damaged_first_entry_fails_the_read_with_no_entries() -> TestResult {
    let (directory, log) = cold_log("cold-first")?;
    damage(&directory, 1, &Damage::Flip)?;
    assert_eq!(shape(&failures(&log, 1..7)), failed_at(1));
    // The same entry in the middle of a longer read, from memory after it.
    assert_eq!(shape(&failures(&log, 1..9)), failed_at(1));
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn a_segment_cut_short_fails_the_read_at_its_first_missing_entry() -> TestResult {
    let (directory, log) = cold_log("cold-cut")?;
    damage(&directory, 4, &Damage::Cut)?;
    // Entries 7 and 8 are in memory still: the read does not skip to them.
    assert_eq!(shape(&failures(&log, 1..9)), failed_at(4));
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn a_damaged_entry_past_the_range_does_not_fail_the_read() -> TestResult {
    let (directory, log) = cold_log("cold-past")?;
    damage(&directory, 5, &Damage::Flip)?;
    let intact: Vec<_> = (1..5).collect();
    for (indexes, failure) in failures(&log, 1..5) {
        assert_eq!((indexes, failure), (intact.clone(), None));
    }
    // The same range read from the damaged entry's neighbour is whole too.
    for (indexes, failure) in failures(&log, 3..5) {
        assert_eq!((indexes, failure), (vec![3, 4], None));
    }
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn an_intact_log_reads_whole_and_a_range_past_its_end_reads_short() -> TestResult {
    let (directory, log) = cold_log("cold-intact")?;
    for (indexes, failure) in failures(&log, 1..9) {
        assert_eq!((indexes, failure), ((1..=LAST).collect(), None));
    }
    // Past the last entry: the entries there are, the rest is no failure.
    for (indexes, failure) in failures(&log, 6..100) {
        assert_eq!((indexes, failure), (vec![6, 7, 8], None));
    }
    for (indexes, failure) in failures(&log, 9..20) {
        assert_eq!((indexes, failure), (Vec::new(), None));
    }
    // Before the first kept entry, after a purge: the entries kept.
    log.purge(id(2))?;
    for (indexes, failure) in failures(&log, 0..5) {
        assert_eq!((indexes, failure), (vec![3, 4], None));
    }
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn a_budget_cut_before_a_damaged_entry_is_no_failure() -> TestResult {
    let (directory, log) = cold_log("cold-budget")?;
    damage(&directory, 4, &Damage::Flip)?;
    // One entry at least, whatever the budget: entry 1 is intact.
    assert_eq!(answer(&log.entries_budgeted(1..9, 10)), (vec![1], None));
    // Entries 1 to 3 reach 250 bytes: entry 4 is not taken, not read.
    assert_eq!(
        answer(&log.entries_budgeted(1..9, 250)),
        (vec![1, 2, 3], None)
    );
    // Entries 1 to 3 are 300 bytes: under 350, entry 4 is taken and fails.
    let (indexes, failure) = answer(&log.entries_budgeted(1..9, 350));
    assert_eq!((indexes, failure.is_some()), (vec![1, 2, 3], true));
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

/// An entry of the node whose stub is given is substituted from what the log
/// keeps of it in memory, never read from its block, so it cannot fail; the
/// other nodes' entries are read as they are, and fail.
#[test]
fn a_substituted_entry_is_never_read_from_disk() -> TestResult {
    let (directory, log) = cold_log("cold-stub")?;
    damage(&directory, 4, &Damage::Flip)?;
    let stub = EntryBytes::from_slice(b"cold-");
    let own = log.entries_substituting(1..9, 1, &stub)?;
    assert_eq!(own.len(), 8);
    assert!(own.iter().all(|(_, entry)| entry.ptr_eq(&stub)));
    let (indexes, failure) = answer(&log.entries_substituting(1..9, 2, &stub));
    assert_eq!((indexes, failure.is_some()), (vec![1, 2, 3], true));
    std::fs::remove_dir_all(directory)?;
    Ok(())
}
