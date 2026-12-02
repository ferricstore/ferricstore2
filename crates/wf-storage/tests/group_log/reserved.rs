//! A segment sets space aside before its appends (ADR-027): an append
//! that changes no file length syncs without committing the file system's
//! journal. Blocks written into that space reach the disk in any order, so
//! recovery cuts a last write that kept a later block without an earlier
//! one, as a torn tail.

use std::path::Path;
use std::sync::Arc;

use wf_storage::log::{GroupLog, GroupLogLimits};

use super::gated::{Gate, Release, Sync, open_gated_with};
use super::{TestResult, directory, record, segment};

fn length(path: &Path) -> TestResult<u64> {
    Ok(std::fs::metadata(path)?.len())
}

/// On Linux a sync that changes the file's length also commits the
/// journal: 2 to 3 times the write and sync of a small append (ADR-027).
/// A clean close gives the space back, so the next open cuts nothing.
#[test]
fn small_appends_leave_the_segment_length_alone() -> TestResult {
    let directory = directory("reserved")?;
    let path = directory.join("log");
    let file = segment(&path, 0)?;
    {
        let (log, _) = GroupLog::open(&path, GroupLogLimits::default())?;
        let first = log.append(record(0))?;
        log.wait_durable(first)?;
        let set_aside = length(&file)?;
        for index in 1..4 {
            let sequence = log.append(record(index))?;
            log.wait_durable(sequence)?;
            assert_eq!(length(&file)?, set_aside, "append {index} grew the file");
        }
    }
    let (_log, recovered) = GroupLog::open(&path, GroupLogLimits::default())?;
    assert_eq!(recovered.records, (0..4).map(record).collect::<Vec<_>>());
    assert_eq!(recovered.truncated_bytes, 0);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

/// Ten 4,000-byte records: two such batches do not share a 64 KiB block.
fn large_batch(first: usize) -> Vec<Vec<u8>> {
    (first..first + 10)
        .map(|index| {
            let mut bytes = record(index);
            bytes.resize(4_000, b'.');
            bytes
        })
        .collect()
}

/// Two batches written together, as two blocks of one write, and then the
/// first block's bytes lost as a crash can lose them: the later block is
/// of the same unsynced write, so the write is cut where it went bad; the
/// next appends follow the cut and the stale block never returns.
#[test]
fn a_last_write_missing_an_earlier_block_is_cut_not_refused() -> TestResult {
    let directory = directory("torn-write")?;
    let path = directory.join("log");
    let limits = GroupLogLimits {
        max_record_bytes: 4_096,
        max_block_bytes: 64 * 1024,
        max_queued_bytes: 1024 * 1024,
        ..GroupLogLimits::default()
    };
    let (lost, kept) = {
        let gate = Gate::new();
        let _release = Release(Arc::clone(&gate));
        let log = open_gated_with(&path, &gate, limits)?;
        log.track_positions();
        let first = log.append(record(0))?;
        assert!(gate.started(1), "the first write did not sync");
        // Queued while the first write syncs, so they go in one write.
        let lost = log.append_batch(large_batch(100))?;
        let kept = log.append_batch(large_batch(200))?;
        gate.set(Sync::Pass);
        log.wait_durable(kept)?;
        let _first = log.position(first);
        let lost = log.position(lost).ok_or("no position")?;
        let kept = log.position(kept).ok_or("no position")?;
        assert_ne!(lost.offset, kept.offset, "the batches shared a block");
        (lost.offset, kept.offset)
    };
    let file = segment(&path, 0)?;
    let mut bytes = std::fs::read(&file)?;
    let lost_block = bytes
        .get_mut(usize::try_from(lost)?..usize::try_from(kept)?)
        .ok_or("no lost block")?;
    lost_block.fill(0);
    std::fs::write(&file, &bytes)?;
    {
        let (log, recovered) = GroupLog::open(&path, limits)?;
        assert_eq!(recovered.records, vec![record(0)]);
        assert!(recovered.truncated_bytes > 0, "nothing was cut");
        let next = log.append(record(1))?;
        log.wait_durable(next)?;
    }
    let (_log, reopened) = GroupLog::open(&path, limits)?;
    assert_eq!(reopened.records, vec![record(0), record(1)]);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}
