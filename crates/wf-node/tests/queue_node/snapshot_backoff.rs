//! A snapshot that keeps failing is not tried at the check interval: each
//! attempt leaves a log segment, and one whose directory sync failed leaves
//! a full snapshot file too, so a persistent fault would fill the disk.

// Permission bits make the faults; other systems have none to count.
#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use wf_node::composition::{QueueNode, QueueNodeConfig};
use wf_storage::log::GroupLogLimits;

use super::{TestResult, claim, complete, completion, create, directory, open_with};

fn snapshot_files(path: &Path) -> TestResult<usize> {
    let mut found = 0;
    for entry in std::fs::read_dir(path.join("snapshots"))? {
        if entry?
            .path()
            .extension()
            .is_some_and(|ext| ext == "snapshot")
        {
            found += 1;
        }
    }
    Ok(found)
}

/// Sets the mode of the snapshots directory: `0o300` renames a snapshot into
/// place and fails its directory sync, `0o700` works.
fn mode(path: &Path, mode: u32) -> TestResult {
    use std::os::unix::fs::PermissionsExt;

    std::fs::set_permissions(
        path.join("snapshots"),
        std::fs::Permissions::from_mode(mode),
    )?;
    Ok(())
}

/// The test's directory: back to a mode that can be listed and removed when
/// the test ends, whichever way it ends.
struct Directory(PathBuf);

impl Drop for Directory {
    fn drop(&mut self) {
        drop(mode(&self.0, 0o700));
        drop(std::fs::remove_dir_all(&self.0));
    }
}

/// A node that snapshots every two segments of a small log.
fn open_small(path: &Path) -> TestResult<QueueNode> {
    open_with(
        path,
        QueueNodeConfig {
            shards: 2,
            log: GroupLogLimits {
                max_segment_bytes: 4_096,
                ..QueueNodeConfig::default().log
            },
            snapshot_segments: 2,
            ..QueueNodeConfig::default()
        },
    )
}

/// 300 Flows created, claimed and completed: the log moves past the point
/// where the next snapshot is due.
fn grow(node: &QueueNode, prefix: &str) -> TestResult {
    let ids: Vec<String> = (0..300).map(|index| format!("{prefix}{index}")).collect();
    for chunk in ids.chunks(100) {
        let chunk: Vec<&str> = chunk.iter().map(String::as_str).collect();
        assert!(create(node, &chunk)?.iter().all(Result::is_ok));
    }
    let jobs = claim(node, 100)?;
    complete(node, jobs.iter().map(completion).collect())?;
    Ok(())
}

/// Whether the snapshots directory refuses its sync: written but not
/// opened, the rename lands and the directory sync fails. Not for a user the
/// permission bits do not bind (root).
fn refuses(node: &QueueNode, path: &Path) -> TestResult<bool> {
    mode(path, 0o300)?;
    let refused = node.snapshot().is_err();
    if !refused {
        mode(path, 0o700)?;
    }
    Ok(refused)
}

/// With the snapshots directory refusing its sync, every attempt renames a
/// snapshot into place and fails after it, and the log stays past the point
/// where the next one is due. Without a wait that grows, the node tries
/// again every 250 ms: about twelve in three seconds.
#[test]
fn failed_snapshots_are_tried_less_and_less_often() -> TestResult {
    let path = Directory(directory("snapshot-backoff")?);
    {
        let node = open_small(&path.0)?;
        if !refuses(&node, &path.0)? {
            return Ok(());
        }
        grow(&node, "b")?;
        std::thread::sleep(Duration::from_secs(3));
    }
    mode(&path.0, 0o700)?;
    let files = snapshot_files(&path.0)?;
    // Attempts at 0, 0.25, 0.75 and 1.75 s, and the manual one above: five,
    // not thirteen; the least is the first retry.
    assert!(
        (3..=7).contains(&files),
        "{files} snapshot files after three seconds of failures"
    );
    Ok(())
}

/// A snapshot in place, here one asked for once the fault is gone, starts
/// the waits again: the next fault is tried at 250 ms, not after the wait
/// the last one grew to.
#[test]
fn a_snapshot_in_place_starts_the_waits_again() -> TestResult {
    let path = Directory(directory("snapshot-backoff-reset")?);
    {
        let node = open_small(&path.0)?;
        if !refuses(&node, &path.0)? {
            return Ok(());
        }
        grow(&node, "r")?;
        std::thread::sleep(Duration::from_secs(3));
        // The fault goes and a snapshot is taken, which removes the ones
        // before it; the next fault is a new one.
        mode(&path.0, 0o700)?;
        node.snapshot()?;
        assert_eq!(snapshot_files(&path.0)?, 1, "the snapshot was taken");
        mode(&path.0, 0o300)?;
        grow(&node, "s")?;
        std::thread::sleep(Duration::from_secs(3));
    }
    mode(&path.0, 0o700)?;
    let files = snapshot_files(&path.0)?;
    // The one that was taken and attempts at 0, 0.25, 0.75 and 1.75 s: five;
    // after the waits the last fault grew to, one or two.
    assert!(
        (4..=7).contains(&files),
        "{files} snapshot files after three seconds of a new fault"
    );
    Ok(())
}
