//! A purge never holds its caller on the disk: `OpenRaft` purges on the
//! member's core, so a purge that waited for its sync stopped the member's
//! heartbeats for as long as the disk took (seconds under load, past the
//! leader's lease). The purge is in order with what follows at once, and
//! the segments behind it go once it is durable.

use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use wf_storage::log::{EntryId, EntryLog, GroupLogLimits};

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
