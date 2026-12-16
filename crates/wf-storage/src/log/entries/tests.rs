//! The entries kept in memory (ADR-018): an append or a truncation costs
//! what it adds or drops, not every entry kept since the last purge, and
//! the kept entries stay one run of indexes.

use std::sync::mpsc;
use std::time::{Duration, Instant};

use super::kept::{Disk, State};
use super::{DirectoryStorage, EntryBytes, EntryId, EntryLog, GroupLog, GroupLogLimits};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn id(term: u64, index: u64) -> EntryId {
    EntryId {
        term,
        node: 1,
        index,
    }
}

fn indexes(state: &State) -> Vec<(u64, u64)> {
    state
        .entries
        .iter()
        .map(|kept| (kept.id.term, kept.id.index))
        .collect()
}

#[test]
fn an_append_does_not_scan_the_entries_kept() -> TestResult {
    let mut state = State::new(usize::MAX, None);
    let bytes = EntryBytes::from_slice(b"entry");
    let started = Instant::now();
    for index in 1..=100_000 {
        state.push(id(1, index), bytes.clone(), (0, Disk::Batch(0, 0)))?;
    }
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(500),
        "100k appends took {elapsed:?}"
    );
    Ok(())
}

#[test]
fn truncations_and_purges_keep_one_run_of_indexes() -> TestResult {
    let mut state = State::new(usize::MAX, None);
    let bytes = EntryBytes::from_slice(b"entry");
    for index in 1..=10 {
        state.push(id(1, index), bytes.clone(), (0, Disk::Batch(0, 0)))?;
    }
    // A new leader's entry replaces the suffix from its index on.
    state.push(id(2, 7), bytes.clone(), (0, Disk::Batch(0, 0)))?;
    assert_eq!(indexes(&state).last(), Some(&(2, 7)));
    assert_eq!(indexes(&state).len(), 7);
    state.truncate(Some(4));
    assert_eq!(
        indexes(&state),
        (1..=4).map(|index| (1, index)).collect::<Vec<_>>()
    );
    state.truncate(Some(9));
    assert_eq!(indexes(&state).len(), 4, "nothing after the last");
    state.truncate(Some(u64::MAX));
    assert_eq!(indexes(&state).len(), 4, "nothing after the last");
    state.purge(id(1, 2));
    assert_eq!(indexes(&state), vec![(1, 3), (1, 4)]);
    state.truncate(Some(1));
    assert_eq!(indexes(&state), vec![], "everything after a purged index");
    assert_eq!(state.last(), Some(id(1, 2)));
    state.push(id(3, 3), bytes, (0, Disk::Batch(0, 0)))?;
    assert_eq!(indexes(&state), vec![(3, 3)]);
    state.truncate(None);
    assert_eq!(indexes(&state), vec![]);
    Ok(())
}

/// Entries 1 to 8 of 100 bytes, the first six on disk only, in a log of
/// `directory`.
fn cold_log(directory: &std::path::Path) -> TestResult<EntryLog> {
    let log = EntryLog::open_keeping(&directory.join("log"), GroupLogLimits::default(), 200)?;
    for index in 1..=8 {
        let (sender, durable) = mpsc::channel();
        log.append(
            vec![(id(1, index), EntryBytes::from_vec(vec![7; 100]))],
            Box::new(move |outcome| {
                let _sent = sender.send(outcome);
            }),
        )?;
        durable.recv_timeout(Duration::from_secs(10))??;
    }
    Ok(log)
}

/// An entry read from disk that a purge or a truncation takes while the read
/// goes on is gone, not unreadable (a purge removes the segments of the
/// entries it drops): the read ends with what it took, where one that fails
/// on an entry the log still keeps is a failure.
#[test]
fn an_entry_taken_while_a_read_goes_on_ends_the_read_short_not_failed() -> TestResult {
    let directory = std::env::temp_dir().join(format!(
        "wf-entries-race-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos())
    ));
    std::fs::create_dir(&directory)?;
    let log = cold_log(&directory)?;
    let kept = |log: &EntryLog, range: std::ops::Range<u64>| {
        let (ready, pending) = log.collect(range, None, None);
        (ready, pending)
    };
    let (ready, pending) = kept(&log, 1..9);
    let (ready_partial, pending_partial) = kept(&log, 4..9);
    let (ready_purged, pending_purged) = kept(&log, 4..9);
    // Segment 0 holds cold entries 1..=6; entries 7..=8 are still in memory.
    std::fs::remove_file(DirectoryStorage::open(&directory.join("log"))?.segment_path(0))?;
    // Nothing took entry 1: it is kept, and cannot be read.
    let failed = log
        .resolve(ready, pending)
        .err()
        .ok_or("the read did not fail")?;
    assert_eq!(
        (failed.prefix.len(), failed.to_string().contains("entry 1 ")),
        (0, true)
    );
    // Purging through 5 takes 4 and 5, so resolve skips them; kept entry 6
    // is still missing from deleted segment 0, so the read fails on 6.
    log.purge(id(1, 5))?;
    let failed_kept = log
        .resolve(ready_partial, pending_partial)
        .err()
        .ok_or("missing kept entry 6 did not fail")?;
    assert_eq!(
        (
            failed_kept.prefix.len(),
            failed_kept.to_string().contains("entry 6 ")
        ),
        (0, true)
    );
    // Purging through 6 takes every entry in segment 0; entries 7 and 8
    // remain kept in memory and must still be returned.
    log.purge(id(1, 6))?;
    let after_purge = log.resolve(ready_purged, pending_purged)?;
    let got: Vec<u64> = after_purge.iter().map(|(entry, _)| entry.index).collect();
    assert_eq!(got, vec![7, 8]);
    // A truncation took entries 6 to 8 on an unpurged log: ends short, not failed.
    let trunc_dir = directory.join("trunc");
    std::fs::create_dir(&trunc_dir)?;
    let trunc_log = cold_log(&trunc_dir)?;
    let (ready_cut, pending_cut) = kept(&trunc_log, 6..9);
    std::fs::remove_file(DirectoryStorage::open(&trunc_dir.join("log"))?.segment_path(0))?;
    trunc_log.truncate_after(Some(5))?;
    assert_eq!(
        trunc_log
            .resolve(ready_cut, pending_cut)
            .map(|read| read.len()),
        Ok(0)
    );
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn the_state_holds_an_entry_until_a_purge_or_a_new_entry_takes_it() -> TestResult {
    let mut state = State::new(usize::MAX, None);
    assert!(!state.holds(id(1, 1)), "an empty log holds nothing");
    let bytes = EntryBytes::from_slice(b"entry");
    for index in 3..=6 {
        state.push(id(1, index), bytes.clone(), (0, Disk::Batch(0, 0)))?;
    }
    assert!(state.holds(id(1, 3)) && state.holds(id(1, 6)));
    assert!(!state.holds(id(1, 2)), "before the first kept");
    assert!(!state.holds(id(1, 7)), "after the last");
    assert!(!state.holds(id(2, 4)), "another term's entry at its index");
    state.purge(id(1, 4));
    assert!(!state.holds(id(1, 4)) && state.holds(id(1, 5)));
    state.push(id(2, 6), bytes, (0, Disk::Batch(0, 0)))?;
    assert!(!state.holds(id(1, 6)), "replaced by a new leader's entry");
    assert!(state.holds(id(2, 6)));
    Ok(())
}

/// A fresh directory for a log under test.
fn scratch_directory(tag: &str) -> TestResult<std::path::PathBuf> {
    let directory = std::env::temp_dir().join(format!(
        "{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos())
    ));
    std::fs::create_dir(&directory)?;
    Ok(directory)
}

/// Replaying a log read every record's bytes into the entry it made: the whole
/// log twice in memory at once at every restart. An entry keeps the bytes of
/// the record it was recovered in, behind its header.
#[test]
fn replay_makes_each_entry_of_the_record_it_was_recovered_in() -> TestResult {
    let directory = scratch_directory("wf-entries-replay")?;
    drop(cold_log(&directory)?);
    let (group, recovered) = GroupLog::open(&directory.join("log"), GroupLogLimits::default())?;
    let spans: Vec<(usize, usize)> = recovered
        .records
        .iter()
        .map(|record| {
            let start = record.as_ptr().addr();
            (start, start.saturating_add(record.len()))
        })
        .collect();
    let state = State::replay(recovered, usize::MAX, &group)?;
    assert_eq!(state.entries.len(), 8);
    assert_eq!(spans.len(), 8);
    for (kept, (start, end)) in state.entries.iter().zip(spans) {
        let bytes = kept.bytes.as_ref().ok_or("an entry not in memory")?;
        assert_eq!(bytes.as_slice(), &[7_u8; 100][..]);
        let at = bytes.as_slice().as_ptr().addr();
        assert!(
            (start..end).contains(&at),
            "entry {} was copied out of its record",
            kept.id.index
        );
    }
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

/// What a restart rebuilds: the entries kept after a truncation and a purge,
/// the vote and the voter mark, whatever the window keeps in memory.
#[test]
fn a_reopened_log_keeps_its_entries_purge_truncation_vote_and_voter() -> TestResult {
    let directory = scratch_directory("wf-entries-reopen")?;
    let path = directory.join("log");
    let limits = GroupLogLimits::default;
    let append = |log: &EntryLog, entry: EntryId, byte: u8| -> TestResult {
        let (sender, durable) = mpsc::channel();
        log.append(
            vec![(entry, EntryBytes::from_vec(vec![byte; 100]))],
            Box::new(move |outcome| {
                let _sent = sender.send(outcome);
            }),
        )?;
        durable.recv_timeout(Duration::from_secs(10))??;
        Ok(())
    };
    {
        let log = EntryLog::open_keeping(&path, limits(), 200)?;
        for index in 1..=8 {
            append(&log, id(1, index), 10 + u8::try_from(index)?)?;
        }
        log.truncate_after(Some(6))?;
        append(&log, id(2, 7), 99)?;
        log.purge(id(1, 2))?;
        log.save_vote(b"vote")?;
        log.save_voter()?;
    }
    let expected: Vec<(EntryId, u8)> = vec![
        (id(1, 3), 13),
        (id(1, 4), 14),
        (id(1, 5), 15),
        (id(1, 6), 16),
        (id(2, 7), 99),
    ];
    for window in [200, usize::MAX] {
        let log = EntryLog::open_keeping(&path, limits(), window)?;
        assert_eq!(log.bounds(), (Some(id(1, 2)), Some(id(2, 7))));
        assert_eq!(log.vote(), Some(b"vote".to_vec()));
        assert!(log.voter());
        let read: Vec<(EntryId, u8)> = log
            .entries(3..8)?
            .into_iter()
            .map(|(entry, bytes)| (entry, bytes.as_slice().first().copied().unwrap_or(0)))
            .collect();
        assert_eq!(read, expected, "window {window}");
        let stub = EntryBytes::from_slice(&[13; 9]);
        let substituted = log.entries_substituting(3..5, 1, &stub)?;
        assert_eq!(substituted[0].1.as_slice(), stub.as_slice());
        assert_eq!(substituted[1].1.len(), 100);
    }
    std::fs::remove_dir_all(directory)?;
    Ok(())
}
