//! The entry log (ADR-018): identified entries, truncations, votes and
//! purges as group log records, replayed on open; appends report durability
//! through their completion; a purge removes whole segments and keeps the
//! vote.

use std::sync::mpsc;
use std::time::Duration;

use wf_storage::log::{
    EntryBytes, EntryId, EntryLog, EntryLogError, GroupLogError, GroupLogLimits,
};

use super::{TestResult, directory};

fn id(term: u64, index: u64) -> EntryId {
    EntryId {
        term,
        node: 1,
        index,
    }
}

fn bytes(index: u64) -> EntryBytes {
    EntryBytes::from_vec(format!("entry-{index}").into_bytes())
}

/// Appends entries `range` in `term` and waits for their completion.
fn append(log: &EntryLog, term: u64, range: std::ops::Range<u64>) -> TestResult {
    let (sender, durable) = mpsc::channel();
    let entries = range.map(|index| (id(term, index), bytes(index))).collect();
    log.append(
        entries,
        Box::new(move |outcome| {
            let _sent = sender.send(outcome);
        }),
    )?;
    durable.recv_timeout(Duration::from_secs(10))??;
    Ok(())
}

fn kept(log: &EntryLog, range: std::ops::Range<u64>) -> TestResult<Vec<(EntryId, EntryBytes)>> {
    Ok(log.entries(range)?)
}

#[test]
fn entries_votes_and_truncations_survive_a_reopen() -> TestResult {
    let directory = directory("entries")?;
    let path = directory.join("log");
    {
        let log = EntryLog::open(&path, GroupLogLimits::default())?;
        assert_eq!(log.bounds(), (None, None));
        append(&log, 1, 1..6)?;
        log.save_vote(b"vote-2")?;
        // A follower drops an uncommitted suffix and takes the new leader's.
        log.truncate_after(Some(3))?;
        append(&log, 2, 4..6)?;
        assert_eq!(
            kept(&log, 3..5)?,
            vec![(id(1, 3), bytes(3)), (id(2, 4), bytes(4))]
        );
    }
    let log = EntryLog::open(&path, GroupLogLimits::default())?;
    assert_eq!(log.bounds(), (None, Some(id(2, 5))));
    assert_eq!(log.vote(), Some(b"vote-2".to_vec()));
    let terms: Vec<u64> = kept(&log, 0..100)?.iter().map(|(id, _)| id.term).collect();
    assert_eq!(terms, vec![1, 1, 1, 2, 2]);
    log.truncate_after(None)?;
    assert_eq!(log.bounds(), (None, None));
    Ok(())
}

#[test]
fn an_entry_that_leaves_a_gap_is_refused() -> TestResult {
    let directory = directory("entries-gap")?;
    let log = EntryLog::open(&directory.join("log"), GroupLogLimits::default())?;
    append(&log, 1, 1..3)?;
    let refused = log.append(vec![(id(1, 5), bytes(5))], Box::new(|_| {}));
    assert_eq!(refused, Err(EntryLogError::Gap { index: 5 }));
    // An overwrite from an index already held replaces the suffix.
    append(&log, 2, 2..3)?;
    assert_eq!(log.bounds(), (None, Some(id(2, 2))));
    Ok(())
}

#[test]
fn a_purge_removes_whole_segments_and_keeps_the_vote() -> TestResult {
    let directory = directory("entries-purge")?;
    let path = directory.join("log");
    let limits = GroupLogLimits {
        max_segment_bytes: 300,
        ..GroupLogLimits::default()
    };
    {
        let log = EntryLog::open(&path, limits)?;
        log.save_vote(b"vote-1")?;
        for index in 1..40 {
            append(&log, 1, index..index + 1)?;
        }
        let before = std::fs::read_dir(&path)?.count();
        log.purge(id(1, 30))?;
        // The segments go once the purge is durable, off this thread.
        let until = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut after = std::fs::read_dir(&path)?.count();
        while after >= before && std::time::Instant::now() < until {
            std::thread::sleep(std::time::Duration::from_millis(10));
            after = std::fs::read_dir(&path)?.count();
        }
        assert!(after < before, "{before} segments, then {after}");
        assert_eq!(log.bounds(), (Some(id(1, 30)), Some(id(1, 39))));
        assert_eq!(kept(&log, 0..31)?, Vec::new());
    }
    let log = EntryLog::open(&path, limits)?;
    assert_eq!(log.bounds(), (Some(id(1, 30)), Some(id(1, 39))));
    assert_eq!(log.vote(), Some(b"vote-1".to_vec()));
    assert_eq!(
        kept(&log, 31..33)?,
        vec![(id(1, 31), bytes(31)), (id(1, 32), bytes(32))]
    );
    // The next entry follows the kept ones; after a purge of everything it
    // follows the purged id.
    log.purge(id(1, 39))?;
    append(&log, 1, 40..41)?;
    assert_eq!(log.bounds(), (Some(id(1, 39)), Some(id(1, 40))));
    Ok(())
}

#[test]
fn a_reopened_log_continues_after_its_last_durable_entry() -> TestResult {
    let directory = directory("entries-reopen")?;
    let path = directory.join("log");
    let log = EntryLog::open(&path, GroupLogLimits::default())?;
    append(&log, 1, 1..2)?;
    drop(log);
    let log = EntryLog::open(&path, GroupLogLimits::default())?;
    assert_eq!(log.bounds(), (None, Some(id(1, 1))));
    let refused = log.append(vec![(id(1, 9), bytes(9))], Box::new(|_| {}));
    assert_eq!(refused, Err(EntryLogError::Gap { index: 9 }));
    append(&log, 1, 2..3)?;
    assert_eq!(log.bounds(), (None, Some(id(1, 2))));
    Ok(())
}

/// The mark that the member votes (ADR-019) survives a reopen and a purge
/// that removes the segment it was written in; a new log has none.
#[test]
fn the_voter_mark_survives_a_reopen_and_a_purge() -> TestResult {
    let directory = directory("entries-voter")?;
    let path = directory.join("log");
    let limits = GroupLogLimits {
        max_segment_bytes: 300,
        ..GroupLogLimits::default()
    };
    {
        let log = EntryLog::open(&path, limits)?;
        assert!(!log.voter());
        log.save_voter()?;
        log.save_voter()?;
        assert!(log.voter());
        for index in 1..40 {
            append(&log, 1, index..index + 1)?;
        }
        log.purge(id(1, 30))?;
    }
    let log = EntryLog::open(&path, limits)?;
    assert!(log.voter());
    assert_eq!(log.bounds(), (Some(id(1, 30)), Some(id(1, 39))));
    let fresh = EntryLog::open(&directory.join("fresh"), limits)?;
    assert!(!fresh.voter());
    Ok(())
}

/// A closed log (its member stopping) refuses every change and changes
/// nothing more, appends included; reading goes on.
#[test]
fn a_closed_entry_log_refuses_every_change_and_still_answers_reads() -> TestResult {
    let directory = directory("entries-close")?;
    let path = directory.join("log");
    let limits = GroupLogLimits {
        max_segment_bytes: 300,
        ..GroupLogLimits::default()
    };
    {
        let log = EntryLog::open(&path, limits)?;
        for index in 1..10 {
            append(&log, 1, index..index + 1)?;
        }
        log.save_vote(b"vote-1")?;
        log.close();
        assert!(log.save_vote(b"vote-2").is_err());
        assert!(log.save_voter().is_err());
        assert!(log.truncate_after(Some(3)).is_err());
        assert!(log.purge(id(1, 8)).is_err());
        assert!(append(&log, 1, 10..11).is_err());
        assert_eq!(log.bounds(), (None, Some(id(1, 9))));
        assert_eq!(log.vote(), Some(b"vote-1".to_vec()));
        assert_eq!(kept(&log, 1..2)?, vec![(id(1, 1), bytes(1))]);
    }
    let log = EntryLog::open(&path, limits)?;
    assert_eq!(log.bounds(), (None, Some(id(1, 9))));
    assert_eq!(log.vote(), Some(b"vote-1".to_vec()));
    assert!(!log.voter());
    assert_eq!(kept(&log, 0..100)?.len(), 9);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

/// A purge removes the segments before its oldest kept entry, which can
/// leave an older purge's mark ahead of entries whose predecessors went
/// with those segments: segment 1 holds 4..=6, the purge to 3 lands at
/// the start of segment 2 ahead of 7 and 8, and the purge to 6 removes
/// segment 1. The log still reopens with every kept entry.
#[test]
fn a_log_reopens_after_a_purge_removed_the_entries_after_an_older_purge() -> TestResult {
    let directory = directory("entries-purged-twice")?;
    let path = directory.join("log");
    // One entry is a 60-byte block: three fit a segment, a fourth or a
    // purge mark after three starts the next.
    let limits = GroupLogLimits {
        max_segment_bytes: 200,
        ..GroupLogLimits::default()
    };
    {
        let log = EntryLog::open(&path, limits)?;
        for index in 1..=6 {
            append(&log, 1, index..index + 1)?;
        }
        log.purge(id(1, 3))?;
        for index in 7..=9 {
            append(&log, 1, index..index + 1)?;
        }
        log.purge(id(1, 6))?;
    }
    let log = EntryLog::open(&path, limits)?;
    assert_eq!(log.bounds(), (Some(id(1, 6)), Some(id(1, 9))));
    assert_eq!(
        kept(&log, 0..100)?,
        (7..=9)
            .map(|index| (id(1, index), bytes(index)))
            .collect::<Vec<_>>()
    );
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

/// Budgeted reads stop once the accumulated entry bytes reach the budget,
/// taking at least one entry and handling mixed evicted and resident ranges.
#[test]
fn entries_budgeted_stops_at_budget_and_handles_evicted_entries() -> TestResult {
    let directory = directory("entries-budgeted")?;
    let path = directory.join("log");
    // Keep only ~2 entries in memory so earlier entries are evicted to disk.
    let log = EntryLog::open_keeping(&path, GroupLogLimits::default(), 200)?;
    let payload = |index: u64| EntryBytes::from_vec(vec![u8::try_from(index).unwrap_or(0); 100]);
    for index in 1..=6 {
        let (sender, durable) = mpsc::channel();
        log.append(
            vec![(id(1, index), payload(index))],
            Box::new(move |outcome| {
                let _sent = sender.send(outcome);
            }),
        )?;
        durable.recv_timeout(Duration::from_secs(10))??;
    }
    assert!(
        log.memory_bytes() <= 200,
        "expected eviction, memory={}",
        log.memory_bytes()
    );
    // Budget smaller than one entry still returns at least one entry.
    let one = log.entries_budgeted(1..7, 10)?;
    assert_eq!(one.len(), 1);
    assert_eq!(one[0], (id(1, 1), payload(1)));
    // Budget of 250 takes entries 1, 2, 3 (300 >= 250) spanning evicted + cold.
    let three = log.entries_budgeted(1..7, 250)?;
    assert_eq!(three.len(), 3);
    for (offset, (entry_id, entry_bytes)) in three.iter().enumerate() {
        let index = u64::try_from(offset).unwrap_or(0).saturating_add(1);
        assert_eq!(*entry_id, id(1, index));
        assert_eq!(*entry_bytes, payload(index));
    }
    // Unbounded budget reads all 6 across evicted and resident entries.
    let all = log.entries_budgeted(1..7, usize::MAX)?;
    assert_eq!(all.len(), 6);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

/// Appends one entry and waits for its durability callback.
fn append_one(log: &EntryLog, entry_id: EntryId, payload: EntryBytes) -> TestResult {
    let (sender, durable) = mpsc::channel();
    log.append(
        vec![(entry_id, payload)],
        Box::new(move |outcome| {
            let _sent = sender.send(outcome);
        }),
    )?;
    durable.recv_timeout(Duration::from_secs(10))??;
    Ok(())
}

/// Prefix substitution replaces matching own-node entries with the stub even
/// after eviction, while returning full payloads for other nodes, other
/// prefixes, and short entries.
#[test]
fn entries_substituting_replaces_own_prefix_even_after_eviction() -> TestResult {
    let directory = directory("entries-substituting")?;
    let path = directory.join("log");
    let log = EntryLog::open_keeping(&path, GroupLogLimits::default(), 1)?;
    let epoch_own: u64 = 0x1122_3344_5566_7788;
    let epoch_old: u64 = 0x99aa_bbcc_ddee_ff00;
    let mut stub_vec = Vec::with_capacity(9);
    stub_vec.push(1);
    stub_vec.extend_from_slice(&epoch_own.to_be_bytes());
    let stub = EntryBytes::from_vec(stub_vec);
    let prefixed = |epoch: u64, tag: u8| {
        let mut raw = Vec::with_capacity(128);
        raw.push(1);
        raw.extend_from_slice(&epoch.to_be_bytes());
        raw.extend_from_slice(&[tag; 119]);
        EntryBytes::from_vec(raw)
    };
    let own_1 = prefixed(epoch_own, 0xAA);
    let old_2 = prefixed(epoch_old, 0xBB);
    let peer_3 = prefixed(epoch_own, 0xCC);
    let blank_4 = EntryBytes::from_slice(&[0]);
    let own_5 = prefixed(epoch_own, 0xDD);
    let tail_6 = prefixed(epoch_own, 0xEE);
    for (node, index, payload) in [
        (1, 1, own_1.clone()),
        (1, 2, old_2.clone()),
        (2, 3, peer_3.clone()),
        (1, 4, blank_4.clone()),
        (1, 5, own_5.clone()),
        (1, 6, tail_6.clone()),
    ] {
        append_one(
            &log,
            EntryId {
                term: 1,
                node,
                index,
            },
            payload,
        )?;
    }

    let replaced = log.entries_substituting(1..7, 1, &stub)?;
    assert_eq!(replaced.len(), 6);
    assert!(replaced[0].1.ptr_eq(&stub), "evicted own entry substituted");
    assert_eq!(replaced[1].1, old_2, "older epoch kept intact");
    assert_eq!(replaced[2].1, peer_3, "other node kept intact");
    assert_eq!(replaced[3].1, blank_4, "short blank entry kept intact");
    assert!(replaced[4].1.ptr_eq(&stub), "own entry 5 substituted");
    assert!(
        replaced[5].1.ptr_eq(&stub),
        "resident own entry 6 substituted"
    );

    let full = log.entries(1..7)?;
    assert_eq!(full[0].1, own_1);
    assert_eq!(full[4].1, own_5);
    assert_eq!(full[5].1, tail_6);

    let port: &dyn wf_ports::consensus::log::ConsensusLog = &log;
    let (sender, durable) = mpsc::channel();
    let seventh = EntryId {
        term: 1,
        node: 1,
        index: 7,
    };
    port.append(
        vec![(seventh, bytes(7))],
        Box::new(move |outcome| {
            let _sent = sender.send(outcome);
        }),
    )?;
    durable.recv_timeout(Duration::from_secs(10))??;
    assert_eq!(port.entries(7..8)?, vec![(seventh, bytes(7))]);

    std::fs::remove_dir_all(directory)?;
    Ok(())
}

/// Pre-validation in `EntryLog::append` rejects a purged index, an oversized
/// entry in a later chunk, and an entry following `u64::MAX` atomically before
/// writing any chunk or wiping `state.entries`.
#[test]
fn append_rejects_purged_index_u64_max_and_oversized_multichunk_atomically() -> TestResult {
    let directory = directory("entries-atomic-validate")?;
    let path = directory.join("log");
    let limits = GroupLogLimits {
        max_record_bytes: 512,
        max_block_bytes: 1024,
        ..GroupLogLimits::default()
    };
    {
        let log = EntryLog::open(&path, limits)?;
        append(&log, 1, 1..6)?;
        log.purge(id(1, 2))?;

        // Purged index must fail with Gap without wiping kept entries 3..=5.
        let purged_err = log.append(vec![(id(1, 2), bytes(2))], Box::new(|_| {}));
        assert_eq!(purged_err, Err(EntryLogError::Gap { index: 2 }));
        assert_eq!(log.bounds(), (Some(id(1, 2)), Some(id(1, 5))));
        assert_eq!(
            kept(&log, 3..6)?,
            vec![
                (id(1, 3), bytes(3)),
                (id(1, 4), bytes(4)),
                (id(1, 5), bytes(5)),
            ]
        );

        // Multi-chunk batch whose last entry exceeds max_record_bytes must
        // reject the entire batch before writing chunk 1.
        let batch = vec![
            (id(1, 6), EntryBytes::from_vec(vec![0x11; 400])),
            (id(1, 7), EntryBytes::from_vec(vec![0x22; 400])),
            (id(1, 8), EntryBytes::from_vec(vec![0x33; 600])),
        ];
        let oversized_err = log.append(batch, Box::new(|_| {}));
        assert_eq!(
            oversized_err,
            Err(EntryLogError::Log(GroupLogError::TooLarge))
        );
        assert_eq!(log.bounds(), (Some(id(1, 2)), Some(id(1, 5))));
    }
    // Reopening confirms chunk 1 of the rejected batch was never persisted.
    {
        let reopened = EntryLog::open(&path, limits)?;
        assert_eq!(reopened.bounds(), (Some(id(1, 2)), Some(id(1, 5))));

        // A valid multi-chunk batch (4 x 400B > 512B target chunk) commits whole.
        let (sender, durable) = mpsc::channel();
        let valid_multi = vec![
            (id(1, 6), EntryBytes::from_vec(vec![0x61; 400])),
            (id(1, 7), EntryBytes::from_vec(vec![0x62; 400])),
            (id(1, 8), EntryBytes::from_vec(vec![0x63; 400])),
            (id(1, 9), EntryBytes::from_vec(vec![0x64; 400])),
        ];
        reopened.append(
            valid_multi,
            Box::new(move |outcome| {
                let _sent = sender.send(outcome);
            }),
        )?;
        durable.recv_timeout(Duration::from_secs(10))??;
        assert_eq!(reopened.bounds(), (Some(id(1, 2)), Some(id(1, 9))));
    }
    let final_log = EntryLog::open(&path, limits)?;
    assert_eq!(final_log.bounds(), (Some(id(1, 2)), Some(id(1, 9))));

    // An entry after `u64::MAX` overflows `next` and is rejected atomically.
    let overflow_log = EntryLog::open(&directory.join("overflow"), limits)?;
    let overflow_err = overflow_log.append(
        vec![(id(1, u64::MAX), bytes(1)), (id(1, 0), bytes(2))],
        Box::new(|_| {}),
    );
    assert_eq!(overflow_err, Err(EntryLogError::Gap { index: 0 }));
    assert_eq!(overflow_log.bounds(), (None, None));

    std::fs::remove_dir_all(directory)?;
    Ok(())
}

fn verify_cold_slice(log: &EntryLog, start: u64, end: u64) -> Result<(), String> {
    let entries = log
        .entries(start..end)
        .map_err(|error| format!("read {start}..{end}: {error}"))?;
    let expected_len = usize::try_from(end.saturating_sub(start)).unwrap_or(0);
    if entries.len() != expected_len {
        return Err(format!(
            "range {start}..{end}: expected {expected_len}, got {}",
            entries.len()
        ));
    }
    for (offset, (entry_id, entry_bytes)) in entries.into_iter().enumerate() {
        let index = start.saturating_add(u64::try_from(offset).unwrap_or(0));
        let expected_byte = u8::try_from(index % 251).unwrap_or(0);
        if entry_id != id(1, index) || entry_bytes.as_slice() != [expected_byte; 128].as_slice() {
            return Err(format!("mismatch at entry {index}"));
        }
    }
    Ok(())
}

fn verify_cold_loop(log: &EntryLog, start: u64, end: u64) -> Result<(), String> {
    for _ in 0..8 {
        verify_cold_slice(log, start, end)?;
    }
    Ok(())
}

/// Multi-slot `BlockCache` and local block caching in `resolve` serve
/// concurrent cold reads across more than 8 evicted blocks accurately.
#[test]
fn multi_slot_block_cache_handles_concurrent_cold_reads() -> TestResult {
    use std::sync::{Arc, Barrier};

    let directory = directory("entries-block-cache")?;
    let log = Arc::new(EntryLog::open_keeping(
        &directory.join("log"),
        GroupLogLimits::default(),
        256,
    )?);
    for index in 1_u64..=40 {
        let byte = u8::try_from(index % 251)?;
        append_one(&log, id(1, index), EntryBytes::from_vec(vec![byte; 128]))?;
    }

    let ranges = [(1_u64, 36_u64), (8, 38), (1, 20), (15, 37)];
    let barrier = Arc::new(Barrier::new(ranges.len()));
    let mut handles = Vec::new();
    for (start, end) in ranges {
        let log = Arc::clone(&log);
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || -> Result<(), String> {
            barrier.wait();
            verify_cold_loop(&log, start, end)
        }));
    }
    for handle in handles {
        handle
            .join()
            .map_err(|_| "cold reader thread panicked")?
            .map_err(std::io::Error::other)?;
    }

    std::fs::remove_dir_all(directory)?;
    Ok(())
}
