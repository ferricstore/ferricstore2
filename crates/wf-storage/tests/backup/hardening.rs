//! Hardening tests for backup restore, clock skew, path containment,
//! truncation detection, snapshot headers, and concurrent access.

use std::path::Path;
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, Ordering};

use wf_storage::backup::{
    BackupDirectory, BackupError, Backups, BaseFile, RESTORING, clear, contains_path,
};
use wf_storage::log::GroupLogLimits;

use super::{ID, TestResult, base, fresh, length, records, segments, store};

#[test]
fn backward_clock_jump_keeps_range_ordered_and_finds_global_first_moment() -> TestResult {
    let root = fresh("clock-skew")?;
    let parts = segments(&root.join("source"), &[&["a", "b", "c"], &["d"]])?;
    let [seg0, seg1] = parts.as_slice() else {
        return Err("two segments".into());
    };
    let len0 = length(seg0)?;
    let len1 = length(seg1)?;
    {
        let backup = BackupDirectory::open(&root, ID)?;
        let mut log = backup.log();
        log.append(0, 0, seg0)?;
        // Wall clock steps backward from 2_000 to 1_500, then moves to 1_800.
        // Leave seg0 open so base 1 and base 2 have separate ranges.
        log.synced(0, len0, 2_000, false)?;
        log.synced(0, len0, 1_500, false)?;
        log.synced(0, len0, 1_800, false)?;
        backup.finish(&base(1, 2_000, 0, (0, len0)))?;
    }

    let before_second = Backups::open(&root)?.only(None)?;
    let [only_base] = before_second.bases() else {
        return Err("one base".into());
    };
    assert_eq!(before_second.range(only_base), Some((1_500, 2_000)));
    assert_eq!(before_second.moment(Some(1_600))?.time, 1_500);

    {
        let backup = BackupDirectory::open(&root, ID)?;
        let mut log = backup.log();
        // A second base after an even deeper backward clock jump to 1_200.
        log.append(1, 0, seg1)?;
        log.synced(1, len1, 1_200, false)?;
        backup.finish(&base(2, 1_200, 1, (1, len1)))?;
    }

    let backup = Backups::open(&root)?.only(None)?;
    let [first_base, second_base] = backup.bases() else {
        return Err("two bases".into());
    };
    assert_eq!(backup.range(first_base), Some((1_500, 2_000)));
    assert_eq!(backup.range(second_base), Some((1_200, 1_200)));
    // Global min across all bases finds 1_200 on base 2 even though base 1 is 1_500.
    let before = backup.moment(Some(1_000));
    assert!(
        matches!(before, Err(BackupError::Before { first: 1_200 })),
        "{before:?}"
    );
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn restore_for_verify_and_multi_level_paths_succeed() -> TestResult {
    let root = fresh("verify-and-nested")?;
    let parts = segments(&root.join("source"), &[&["alpha", "beta"]])?;
    let [seg0] = parts.as_slice() else {
        return Err("one segment".into());
    };
    let payload = b"nested-cold-payload";
    let payload_path = root.join("payload");
    std::fs::write(&payload_path, payload)?;
    {
        let backup = BackupDirectory::open(&root, ID)?;
        let mut log = backup.log();
        log.append(0, 0, seg0)?;
        log.synced(0, length(seg0)?, 1_000, false)?;
        let digest = store(&backup, &payload_path, length(payload)?)?;
        let mut taken = base(1, 1_000, 0, (0, length(seg0)?));
        taken.files = vec![BaseFile {
            digest,
            length: length(payload)?,
            modified: 1,
            path: "cold/tier1/nested/7.cold".into(),
        }];
        backup.finish(&taken)?;
    }

    let backup = Backups::open(&root)?.only(None)?;
    let moment = backup.moment(None)?;

    let durable_target = root.join("durable");
    backup.restore(&moment, &durable_target, GroupLogLimits::default())?;
    assert_eq!(
        std::fs::read(durable_target.join("cold/tier1/nested/7.cold"))?,
        payload
    );
    assert_eq!(records(&durable_target.join("log"))?, ["alpha", "beta"]);
    assert!(!durable_target.join(RESTORING).exists());

    let scratch = root.join("scratch");
    backup.restore_for_verify(&moment, &scratch, GroupLogLimits::default())?;
    assert_eq!(
        std::fs::read(scratch.join("cold/tier1/nested/7.cold"))?,
        payload
    );
    assert_eq!(records(&scratch.join("log"))?, ["alpha", "beta"]);
    assert!(!scratch.join(RESTORING).exists());
    clear(&scratch)?;
    assert!(!scratch.exists());

    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn snapshot_header_reads_up_to_32_bytes_and_detects_truncation() -> TestResult {
    let root = fresh("snapshot-header")?;
    let small_bytes = b"short-hdr!";
    let large_bytes: Vec<u8> = (0_u8..64).collect();
    let small_src = root.join("small");
    let large_src = root.join("large");
    std::fs::write(&small_src, small_bytes)?;
    std::fs::write(&large_src, &large_bytes)?;
    let large_digest;
    {
        let backup = BackupDirectory::open(&root, ID)?;
        let mut log = backup.log();
        log.append(0, 0, b"log")?;
        log.synced(0, 3, 1_000, false)?;

        // Base 1: no snapshot file listed.
        backup.finish(&base(1, 1_000, 0, (0, 3)))?;

        // Base 2: 10-byte snapshot file.
        let small_digest = store(&backup, &small_src, length(small_bytes)?)?;
        let mut b2 = base(2, 2_000, 0, (0, 3));
        b2.files = vec![BaseFile {
            digest: small_digest,
            length: length(small_bytes)?,
            modified: 1,
            path: "snapshots/00000000000000000002.snapshot".into(),
        }];
        backup.finish(&b2)?;

        // Base 3: 64-byte snapshot file.
        large_digest = store(&backup, &large_src, length(&large_bytes)?)?;
        let mut b3 = base(3, 3_000, 0, (0, 3));
        b3.files = vec![BaseFile {
            digest: large_digest.clone(),
            length: length(&large_bytes)?,
            modified: 1,
            path: "snapshots/00000000000000000003.snapshot".into(),
        }];
        backup.finish(&b3)?;
    }

    let backup = Backups::open(&root)?.only(None)?;
    let [b1, b2, b3] = backup.bases() else {
        return Err("three bases".into());
    };
    assert_eq!(backup.snapshot_header(b1)?, None);
    assert_eq!(backup.snapshot_header(b2)?, Some(small_bytes.to_vec()));
    assert_eq!(
        backup.snapshot_header(b3)?,
        Some(large_bytes.get(..32).ok_or("32 bytes")?.to_vec())
    );

    // Truncate the stored snapshot file below 32 bytes -> Damaged.
    std::fs::write(root.join(ID).join("files").join(large_digest), [1_u8; 16])?;
    let damaged = backup.snapshot_header(b3);
    assert!(
        matches!(damaged, Err(BackupError::Damaged(_))),
        "{damaged:?}"
    );
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn truncated_base_file_and_truncated_segment_return_damaged() -> TestResult {
    let root = fresh("truncated")?;
    let parts = segments(&root.join("source"), &[&["one", "two"]])?;
    let [seg0] = parts.as_slice() else {
        return Err("one segment".into());
    };
    let file_bytes = b"0123456789abcdef";
    let file_src = root.join("snap");
    std::fs::write(&file_src, file_bytes)?;
    let digest;
    {
        let backup = BackupDirectory::open(&root, ID)?;
        let mut log = backup.log();
        log.append(0, 0, seg0)?;
        log.synced(0, length(seg0)?, 1_000, false)?;
        digest = store(&backup, &file_src, length(file_bytes)?)?;
        let mut taken = base(1, 1_000, 0, (0, length(seg0)?));
        taken.files = vec![BaseFile {
            digest: digest.clone(),
            length: length(file_bytes)?,
            modified: 1,
            path: "snapshots/1.snapshot".into(),
        }];
        backup.finish(&taken)?;
    }

    // Truncate base file -> Damaged.
    let kept_file = root.join(ID).join("files").join(digest);
    std::fs::write(&kept_file, b"0123")?;
    let backup = Backups::open(&root)?.only(None)?;
    let moment = backup.moment(None)?;
    let file_err = backup.restore(&moment, &root.join("out-file"), GroupLogLimits::default());
    assert!(
        matches!(file_err, Err(BackupError::Damaged(_))),
        "{file_err:?}"
    );

    // Restore base file, then truncate log segment -> Damaged.
    std::fs::write(&kept_file, file_bytes)?;
    let seg_path = root.join(ID).join("log/00000000000000000000.wfgl");
    let shorter = seg0.len().saturating_sub(5);
    std::fs::write(seg_path, seg0.get(..shorter).ok_or("shorter")?)?;
    let log_err = backup.restore(&moment, &root.join("out-log"), GroupLogLimits::default());
    assert!(
        matches!(log_err, Err(BackupError::Damaged(_))),
        "{log_err:?}"
    );

    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn concurrent_prepare_and_existing_restoring_marker_are_refused() -> TestResult {
    let root = fresh("concurrent-prepare")?;
    let parts = segments(&root.join("source"), &[&["x"]])?;
    let [seg0] = parts.as_slice() else {
        return Err("one segment".into());
    };
    {
        let backup = BackupDirectory::open(&root, ID)?;
        let mut log = backup.log();
        log.append(0, 0, seg0)?;
        log.synced(0, length(seg0)?, 1_000, false)?;
        backup.finish(&base(1, 1_000, 0, (0, length(seg0)?)))?;
    }

    let backup = Backups::open(&root)?.only(None)?;
    let moment = backup.moment(None)?;

    // Existing restoring marker refuses and leaves the marker intact.
    let marked = root.join("marked");
    std::fs::create_dir(&marked)?;
    std::fs::write(marked.join(RESTORING), b"in progress")?;
    let refused = backup.restore(&moment, &marked, GroupLogLimits::default());
    assert!(
        matches!(refused, Err(BackupError::Refused(_))),
        "{refused:?}"
    );
    assert!(marked.join(RESTORING).exists());

    // Two threads racing into the same target: one succeeds, one is Refused.
    let shared = root.join("raced");
    let barrier = Barrier::new(2);
    let (first, second) = std::thread::scope(|scope| {
        let run = || {
            barrier.wait();
            backup.restore_for_verify(&moment, &shared, GroupLogLimits::default())
        };
        let a = scope.spawn(run);
        let b = scope.spawn(run);
        (a.join(), b.join())
    });
    let mut ok = 0_u32;
    let mut refused_count = 0_u32;
    for joined in [first, second] {
        let outcome = joined.map_err(|_| "restore thread panicked")?;
        match outcome {
            Ok(()) => ok += 1,
            Err(BackupError::Refused(_)) => refused_count += 1,
            Err(other) => return Err(format!("unexpected error: {other:?}").into()),
        }
    }
    assert_eq!((ok, refused_count), (1, 1));
    std::fs::remove_dir_all(root)?;
    Ok(())
}

fn restore_once(root: &Path, restored: u32) -> Result<(), String> {
    let target = root.join(format!("scratch-{restored}"));
    let held = Backups::open(root)
        .and_then(|backups| backups.only(None))
        .map_err(|error| format!("after {restored} restores: {error}"))?;
    let moment = held
        .moment(None)
        .map_err(|error| format!("after {restored} restores: {error}"))?;
    held.restore_for_verify(&moment, &target, GroupLogLimits::default())
        .map_err(|error| format!("after {restored} restores: {error}"))?;
    let got = records(&target.join("log")).map_err(|error| format!("records: {error}"))?;
    if got.is_empty() || !got.iter().all(|record| record == "hello") {
        return Err(format!("unexpected records: {got:?}"));
    }
    clear(&target).map_err(|error| format!("clear: {error}"))
}

#[test]
fn concurrent_restore_during_prune_succeeds() -> TestResult {
    let root = fresh("concurrent-prune-restore")?;
    let parts = segments(&root.join("source"), &[&["hello"]])?;
    let [seg_bytes] = parts.as_slice() else {
        return Err("one segment".into());
    };
    let seg_len = length(seg_bytes)?;
    let backup = BackupDirectory::open(&root, ID)?;
    let mut log = backup.log();
    let mut add = |segment: u64| -> TestResult {
        log.append(segment, 0, seg_bytes)?;
        log.synced(segment, seg_len, segment, false)?;
        log.synced(segment, seg_len, segment, true)?;
        backup.finish(&base(segment, segment, segment, (segment, seg_len)))?;
        Ok(())
    };
    for segment in 1..=10 {
        add(segment)?;
    }
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| -> TestResult {
        let reader = scope.spawn(|| -> Result<u32, String> {
            let mut restored = 0_u32;
            while !done.load(Ordering::Acquire) || restored == 0 {
                restore_once(&root, restored)?;
                restored += 1;
            }
            Ok(restored)
        });
        // Prune strictly below 10 so any newest moment picked (>= 10) stays valid.
        let written = (11..=25).try_for_each(|segment| {
            add(segment)?;
            backup.prune(segment.saturating_sub(16))?;
            Ok(())
        });
        done.store(true, Ordering::Release);
        let restored = reader.join().map_err(|_| "reader panicked")??;
        assert!(restored > 0);
        written
    })?;
    drop(backup);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[cfg(unix)]
#[test]
fn contains_path_handles_relative_dot_dotdot_nonexistent_and_symlinks() -> TestResult {
    use std::os::unix::fs::symlink;

    let root = fresh("contains-path")?;
    let outer = root.join("data");
    let sibling = root.join("data2");
    let outside = root.join("outside");
    std::fs::create_dir(&outer)?;
    std::fs::create_dir(&sibling)?;
    std::fs::create_dir(&outside)?;

    assert!(contains_path(&outer, &outer));
    assert!(contains_path(&outer, &outer.join("backup")));
    assert!(contains_path(&outer, &outer.join("a/b/c")));
    assert!(contains_path(&outer, &outer.join("./sub/../backup")));
    assert!(!contains_path(&outer, &sibling));
    assert!(!contains_path(&outer, &outer.join("../data2")));
    assert!(!contains_path(&outer, &outer.join("missing/../../outside")));

    // Relative paths normalized consistently without changing process cwd.
    assert!(contains_path(Path::new("./rel-a"), Path::new("rel-a/sub")));
    assert!(!contains_path(
        Path::new("rel-a"),
        Path::new("rel-a/../rel-b")
    ));

    // Symlinks pointing inside and outside outer.
    let link_inside = root.join("link-to-data");
    symlink(&outer, &link_inside)?;
    assert!(contains_path(&outer, &link_inside.join("sub/deep")));
    assert!(contains_path(&link_inside, &outer.join("sub/deep")));

    let link_outside = outer.join("escape");
    symlink(&outside, &link_outside)?;
    assert!(!contains_path(&outer, &link_outside));
    assert!(!contains_path(&outer, &link_outside.join("nested")));

    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[cfg(unix)]
#[test]
fn contains_path_resolves_dangling_symlinks_and_stops_on_loops() -> TestResult {
    use std::os::unix::fs::symlink;

    let root = fresh("contains-dangling")?;
    let missing_data = root.join("not-yet-created-data");

    // Absolute dangling symlink targeting a non-existent data_dir.
    let dangling_abs = root.join("dangling-abs");
    symlink(missing_data.join("backup"), &dangling_abs)?;
    assert!(contains_path(&missing_data, &dangling_abs));
    assert!(contains_path(&missing_data, &dangling_abs.join("nested")));

    // Relative dangling symlink targeting the non-existent data_dir.
    let sub = root.join("sub");
    std::fs::create_dir(&sub)?;
    let dangling_rel = sub.join("dangling-rel");
    symlink(Path::new("../not-yet-created-data/backup"), &dangling_rel)?;
    assert!(contains_path(&missing_data, &dangling_rel));
    assert!(contains_path(&missing_data, &dangling_rel.join("deep")));

    // Chained dangling symlinks.
    let chained = root.join("dangling-chain");
    symlink(&dangling_rel, &chained)?;
    assert!(contains_path(&missing_data, &chained));

    // Dangling symlink pointing outside an existing outer directory.
    let outer = root.join("existing-data");
    std::fs::create_dir(&outer)?;
    let dangling_escape = outer.join("escape");
    symlink(root.join("missing-outside/backup"), &dangling_escape)?;
    assert!(!contains_path(&outer, &dangling_escape));

    // Symlink cycle must terminate cleanly via the hop limit.
    let loop_a = root.join("loop-a");
    let loop_b = root.join("loop-b");
    symlink(&loop_b, &loop_a)?;
    symlink(&loop_a, &loop_b)?;
    assert!(!contains_path(&outer, &loop_a));

    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn range_and_moment_respect_closed_chains_gaps_and_ready_segment() -> TestResult {
    let root = fresh("summary-range")?;
    {
        let backup = BackupDirectory::open(&root, ID)?;
        let mut log = backup.log();
        log.append(0, 0, b"0000")?;
        log.synced(0, 4, 1_000, false)?;
        log.synced(0, 4, 1_500, true)?;

        log.append(1, 0, b"11112222")?;
        log.synced(1, 4, 2_000, false)?;
        log.synced(1, 8, 2_500, false)?;
        log.synced(1, 8, 2_600, true)?;

        // Segment 2 stays open (breaks chain before segment 3) with a backward timestamp.
        log.append(2, 0, b"3333")?;
        log.synced(2, 4, 1_800, false)?;

        log.append(3, 0, b"4444")?;
        log.synced(3, 4, 5_000, false)?;

        backup.finish(&base(1, 1_000, 0, (1, 8)))?;
        backup.finish(&base(2, 2_000, 0, (3, 4)))?;
        backup.finish(&base(3, 5_000, 3, (3, 4)))?;
    }

    let backup = Backups::open(&root)?.only(None)?;
    let [b1, b2, b3] = backup.bases() else {
        return Err("three bases".into());
    };
    assert_eq!(backup.range(b1), Some((1_800, 2_500)));
    assert_eq!(backup.range(b2), None);
    assert_eq!(backup.range(b3), Some((5_000, 5_000)));
    assert_eq!(backup.moment(Some(1_900))?.until, (2, 4));
    assert!(matches!(
        backup.moment(Some(1_700)),
        Err(BackupError::Before { first: 1_800 })
    ));

    std::fs::remove_dir_all(root)?;
    Ok(())
}
