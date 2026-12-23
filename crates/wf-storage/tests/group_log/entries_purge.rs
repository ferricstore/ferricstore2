//! A purge never holds its caller on the disk: `OpenRaft` purges on the
//! member's core, so a purge that waited for its sync stopped the member's
//! heartbeats for as long as the disk took (seconds under load, past the
//! leader's lease). The purge is in order with what follows at once, and
//! the segments behind it go once it is durable.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use wf_storage::log::{DirectoryStorage, EntryId, EntryLog, GroupLogLimits, SegmentStorage};

use super::gated::{Gate, Release, Sync, open_gated_entries};
use super::{TestResult, directory};

const SEGMENT_BYTES: u64 = 16 * 1024;

fn id(index: u64) -> EntryId {
    EntryId {
        term: 1,
        node: 1,
        index,
    }
}

/// Appends entries `range` of 2 KiB each, waiting for each one's sync.
fn append(log: &EntryLog, range: std::ops::Range<u64>) -> TestResult {
    for index in range {
        let (sender, durable) = mpsc::channel();
        log.append(
            vec![(id(index), vec![u8::try_from(index % 251)?; 2048].into())],
            Box::new(move |outcome| {
                let _sent = sender.send(outcome);
            }),
        )?;
        durable.recv_timeout(Duration::from_secs(10))??;
    }
    Ok(())
}

fn segments(path: &std::path::Path) -> TestResult<usize> {
    Ok(std::fs::read_dir(path)?.count())
}

#[test]
fn a_purge_returns_before_its_sync_and_its_segments_go_once_durable() -> TestResult {
    let path = directory("entries-purge")?.join("log");
    let gate = Gate::new();
    gate.set(Sync::Pass);
    let log = Arc::new(open_gated_entries(&path, &gate, SEGMENT_BYTES)?);
    // Dropped before the log, so a failed assertion lets its syncs pass.
    let _release = Release(Arc::clone(&gate));
    log.save_vote(b"first")?;
    append(&log, 1..41)?;
    let before = segments(&path)?;
    assert!(before > 2, "{before} segments");
    gate.set(Sync::Held);
    let (sender, purged) = mpsc::channel();
    let purging = Arc::clone(&log);
    std::thread::spawn(move || {
        let _sent = sender.send(purging.purge(id(30)));
    });
    purged.recv_timeout(Duration::from_secs(2))??;
    assert_eq!(log.bounds(), (Some(id(30)), Some(id(40))));
    assert_eq!(log.entries(1..31)?, Vec::new());
    assert_eq!(
        segments(&path)?,
        before,
        "removed before the purge was durable"
    );
    gate.set(Sync::Pass);
    // A vote saved after the purge is the one a reopen finds.
    log.save_vote(b"second")?;
    let until = Instant::now() + Duration::from_secs(5);
    while segments(&path)? >= before && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(segments(&path)? < before, "no segment removed");
    log.close();
    drop(log);
    let reopened = EntryLog::open(&path, GroupLogLimits::default())?;
    assert_eq!(reopened.bounds(), (Some(id(30)), Some(id(40))));
    assert_eq!(reopened.vote().as_deref(), Some(&b"second"[..]));
    Ok(())
}

/// Serializing `save_vote`, `save_voter`, and `purge` under `EntryLog`'s write
/// lock ensures a concurrent `purge` never overwrites a newer vote with a
/// stale one or drops the voter mark across segment deletion and reopen.
#[test]
fn concurrent_purge_preserves_voter_and_latest_vote() -> TestResult {
    use std::sync::Barrier;

    let dir = directory("entries-purge-vote-race")?;
    let path = dir.join("log");
    let limits = GroupLogLimits {
        max_segment_bytes: 4 * 1024,
        ..GroupLogLimits::default()
    };
    let log = Arc::new(EntryLog::open(&path, limits)?);
    append(&log, 1..31)?;

    let barrier = Arc::new(Barrier::new(2));
    let voter_log = Arc::clone(&log);
    let voter_barrier = Arc::clone(&barrier);
    let vote_thread = std::thread::spawn(move || -> Result<(), String> {
        voter_barrier.wait();
        voter_log
            .save_voter()
            .map_err(|error| format!("save_voter: {error}"))?;
        for round in 1_u32..=15 {
            let vote = format!("vote-{round:04}");
            voter_log
                .save_vote(vote.as_bytes())
                .map_err(|error| format!("save_vote {round}: {error}"))?;
        }
        Ok(())
    });

    let purge_log = Arc::clone(&log);
    let purge_barrier = Arc::clone(&barrier);
    let purge_thread = std::thread::spawn(move || -> Result<(), String> {
        purge_barrier.wait();
        for upto in (5_u64..=25).step_by(5) {
            purge_log
                .purge(id(upto))
                .map_err(|error| format!("purge {upto}: {error}"))?;
        }
        Ok(())
    });

    vote_thread
        .join()
        .map_err(|_| "vote thread panicked")?
        .map_err(std::io::Error::other)?;
    purge_thread
        .join()
        .map_err(|_| "purge thread panicked")?
        .map_err(std::io::Error::other)?;

    // Flush one more entry so all earlier purge batches are durable before reopen.
    append(&log, 31..32)?;
    drop(log);

    let reopened = EntryLog::open(&path, limits)?;
    assert!(reopened.voter(), "voter mark must survive concurrent purge");
    assert_eq!(
        reopened.vote().as_deref(),
        Some(b"vote-0015".as_slice()),
        "latest vote must survive concurrent purge"
    );
    assert_eq!(reopened.bounds(), (Some(id(25)), Some(id(31))));
    drop(reopened);
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

/// A backup keeps the segments it has not copied (ADR-052): a purge drops its
/// entries and removes no segment the backup needs; the next one removes them
/// once it does not.
#[test]
fn a_purge_leaves_the_segments_a_backup_holds_back() -> TestResult {
    let path = directory("entries-held-back")?.join("log");
    let limits = GroupLogLimits {
        max_segment_bytes: SEGMENT_BYTES,
        ..GroupLogLimits::default()
    };
    let log = EntryLog::open(&path, limits)?;
    append(&log, 1..41)?;
    let needed = Arc::new(AtomicU64::new(1));
    let asked = Arc::clone(&needed);
    log.hold_back(Box::new(move |before| {
        before.min(asked.load(Ordering::SeqCst))
    }));
    let of_31 = log.segment_from(31).ok_or("entry 31 is kept")?;
    assert!(of_31 > 1, "entry 31 is in segment {of_31}");
    log.purge(id(30))?;
    assert_eq!(log.segment_from(30), None, "purged");
    assert_eq!(log.segment_from(31), Some(of_31));
    // The next entry goes to the current segment or a later one.
    let (current, _) = log.group_log().durable_end();
    assert_eq!(log.segment_from(41), Some(current));
    log.settle()?;
    let oldest = || -> TestResult<Option<u64>> {
        let storage = DirectoryStorage::open(&path)?;
        Ok(storage.segments()?.into_iter().min())
    };
    let until = Instant::now() + Duration::from_secs(5);
    while oldest()? != Some(1) && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(oldest()?, Some(1), "segment 0 alone may go");
    needed.store(u64::MAX, Ordering::SeqCst);
    log.purge(id(31))?;
    let until = Instant::now() + Duration::from_secs(5);
    while oldest()?.is_some_and(|oldest| oldest < of_31) && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(oldest()? >= Some(of_31));
    Ok(())
}

/// A log goes on from the last entry a snapshot brought that it did not have:
/// another entry at the same index is not that one (ADR-052).
#[test]
fn a_log_knows_where_it_skipped_entries() -> TestResult {
    let path = directory("entries-from")?.join("log");
    let log = EntryLog::open(&path, GroupLogLimits::default())?;
    append(&log, 1..6)?;
    log.purge(id(5))?;
    assert_eq!(log.goes_on_from(), 0, "it held them all");
    append(&log, 6..10)?;
    // The group committed another entry 8 than the one this member took.
    let other = EntryId {
        term: 2,
        node: 2,
        index: 8,
    };
    log.purge(other)?;
    assert_eq!(log.goes_on_from(), 8);
    log.settle()?;
    drop(log);
    let log = EntryLog::open(&path, GroupLogLimits::default())?;
    assert_eq!(log.goes_on_from(), 8);
    Ok(())
}
