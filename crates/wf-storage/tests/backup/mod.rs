//! The backup directory (ADR-049): what a node writes there is found again
//! after a crash, and a restore gives back a base's files and the log cut at
//! the moment asked for, or refuses.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use wf_storage::backup::{BackupDirectory, Base};
use wf_storage::log::{DirectoryStorage, GroupLog, GroupLogLimits};

mod directory;
mod hardening;
mod identity;
mod kind;
mod links;
mod member;
mod restore;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const ID: &str = "0193e1a0-0000-7000-8000-000000000001";

static NEXT: AtomicU64 = AtomicU64::new(0);

/// A fresh directory; removed by the test that made it.
fn fresh(tag: &str) -> TestResult<PathBuf> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let path = std::env::temp_dir().join(format!(
        "wf-backup-{}-{nanos}-{}-{tag}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir(&path)?;
    Ok(path)
}

/// Copies in one step, with nothing to do in between.
fn store(backup: &BackupDirectory, source: &Path, length: u64) -> TestResult<String> {
    Ok(backup.store(source, length, &mut || Ok(()))?)
}

/// A log in `directory` of a segment for each of `parts`, a record for each
/// of its names; returns the segments' bytes.
fn segments(directory: &Path, parts: &[&[&str]]) -> TestResult<Vec<Vec<u8>>> {
    let (log, _) = GroupLog::open(directory, GroupLogLimits::default())?;
    for (index, part) in parts.iter().enumerate() {
        if index > 0 {
            log.rotate()?;
        }
        for name in *part {
            let sequence = log.append(name.as_bytes().to_vec())?;
            log.wait_durable(sequence)?;
        }
    }
    drop(log);
    let storage = DirectoryStorage::open(directory)?;
    (0..parts.len())
        .map(|index| Ok(std::fs::read(storage.segment_path(u64::try_from(index)?))?))
        .collect()
}

/// The records of the log in `directory`.
fn records(directory: &Path) -> TestResult<Vec<String>> {
    let (_, recovered) = GroupLog::open(directory, GroupLogLimits::default())?;
    Ok(recovered
        .records
        .iter()
        .map(|record| String::from_utf8_lossy(record).into_owned())
        .collect())
}

fn length(bytes: &[u8]) -> TestResult<u64> {
    Ok(u64::try_from(bytes.len())?)
}

/// A base taken at `taken` whose log starts at `segment` and that is whole at
/// `ready`, with no files.
fn base(snapshot: u64, taken: u64, segment: u64, ready: (u64, u64)) -> Base {
    Base {
        id: ID.to_owned(),
        release: "0.0.0".to_owned(),
        member: None,
        taken,
        shards: 2,
        snapshot,
        segment,
        ready,
        files: Vec::new(),
    }
}
