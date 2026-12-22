//! What a backup asks of a running log (ADR-049): how far each segment is
//! durable, and its bytes up to there; and an open that hands the records
//! over a segment at a time.

use std::sync::Arc;

use wf_storage::log::{DirectoryStorage, GroupLog, GroupLogError, GroupLogLimits, SegmentStorage};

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
