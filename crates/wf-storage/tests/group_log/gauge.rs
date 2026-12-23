//! What a log tells of itself (ADR-051): its syncs and how long they took,
//! what it wrote, what waits to be written, and that it refuses writes.

use std::sync::Arc;
use std::time::Duration;

use wf_storage::log::{EntryLog, GroupLog, GroupLogLimits, LogReading, SYNC_BOUNDS_NS};

use super::gated::{Gate, Release, Sync, open_gated};
use super::{TestResult, directory, record};

#[test]
fn a_log_tells_its_syncs_and_what_it_wrote() -> TestResult {
    let directory = directory("gauge")?;
    let (log, _) = GroupLog::open(&directory.join("log"), GroupLogLimits::default())?;
    let gauge = log.gauge();
    assert_eq!(gauge.read(), LogReading::default());
    for index in 0..5 {
        let sequence = log.append(record(index))?;
        log.wait_durable(sequence)?;
    }
    let read = gauge.read();
    assert_eq!(read.syncs.counts.iter().sum::<u64>(), log.sync_count());
    assert!(read.syncs.total_ns > 0);
    assert_eq!(read.written_bytes, log.durable_end().1);
    assert_eq!((read.failed, read.queued_bytes), (false, 0));
    // The gauge does not keep the log open; a closed one refuses writes.
    log.close();
    drop(log);
    assert!(gauge.read().failed);
    GroupLog::open(&directory.join("log"), GroupLogLimits::default())?;
    Ok(())
}

#[test]
fn a_slow_sync_shows_in_its_time_and_in_what_waits_and_a_failed_one_fails_the_log() -> TestResult {
    let directory = directory("gauge-slow")?;
    let gate = Gate::new();
    let log = open_gated(&directory.join("log"), &gate)?;
    let _release = Release(Arc::clone(&gate));
    let gauge = log.gauge();
    let slow = log.append(vec![b'a'; 100])?;
    assert!(gate.started(1), "the writer holds the first batch");
    log.append(vec![b'b'; 500])?;
    let waiting = gauge.read();
    assert!(waiting.queued_bytes >= 500, "{waiting:?}");
    assert_eq!(waiting.syncs.counts.iter().sum::<u64>(), 0, "{waiting:?}");
    std::thread::sleep(Duration::from_millis(30));
    gate.set(Sync::Pass);
    log.wait_durable(slow.saturating_add(1))?;
    let read = gauge.read();
    let quick = SYNC_BOUNDS_NS.partition_point(|most| *most < 30_000_000);
    let slow: u64 = read.syncs.counts.iter().skip(quick).sum();
    assert!(slow >= 1, "{read:?}");
    assert!(read.syncs.total_ns >= 30_000_000, "{read:?}");
    assert_eq!(read.queued_bytes, 0);

    gate.set(Sync::Fail);
    let lost = log.append(record(0))?;
    assert!(log.wait_durable(lost).is_err());
    let failed = gauge.read();
    assert!(failed.failed);
    // What was never durable is not counted as written.
    assert_eq!(failed.written_bytes, read.written_bytes);
    assert_eq!(failed.syncs, read.syncs);
    Ok(())
}

#[test]
fn an_entry_log_tells_the_same() -> TestResult {
    let directory = directory("gauge-entries")?;
    let log = EntryLog::open(&directory.join("log"), GroupLogLimits::default())?;
    let gauge = log.gauge();
    log.save_vote(b"vote")?;
    let read = gauge.read();
    assert_eq!(read.syncs.counts.iter().sum::<u64>(), 1);
    assert!(read.written_bytes > 0 && !read.failed);
    Ok(())
}
