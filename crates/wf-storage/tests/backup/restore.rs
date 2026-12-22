//! The reader's side: the moment asked for, or the last before it, from the
//! newest base that reaches it; never a gap, a damaged file or a directory in
//! use.

use std::path::{Path, PathBuf};

use wf_storage::backup::{BackupDirectory, BackupError, Backups, BaseFile, RESTORING};
use wf_storage::log::GroupLogLimits;

use super::{ID, TestResult, base, fresh, length, records, segments, store};

/// A backup of two bases over three segments: `a` at 1000 and `b` at 2000 in
/// the first, `c` at 3000 in the second and `d` at 4000 in the third, whose
/// base is the second one.
fn two_bases(tag: &str) -> TestResult<PathBuf> {
    let root = fresh(tag)?;
    let one = segments(&root.join("source-a"), &[&["a"]])?;
    let parts = segments(&root.join("source"), &[&["a", "b"], &["c"], &["d"]])?;
    let ([only_a], [first, second, third]) = (one.as_slice(), parts.as_slice()) else {
        return Err("segments".into());
    };
    let backup = BackupDirectory::open(&root, ID)?;
    let mut log = backup.log();
    for (snapshot, bytes) in [(1_u64, b"one"), (2, b"two")] {
        std::fs::write(root.join(format!("state-{snapshot}")), bytes)?;
    }
    log.append(0, 0, first)?;
    log.synced(0, length(only_a)?, 1_000, false)?;
    let mut taken = base(1, 900, 0, (0, length(only_a)?));
    taken.files = vec![BaseFile {
        digest: store(&backup, &root.join("state-1"), 3)?,
        length: 3,
        modified: 1,
        path: "snapshots/1.snapshot".into(),
    }];
    backup.finish(&taken)?;
    log.synced(0, length(first)?, 2_000, false)?;
    log.synced(0, length(first)?, 3_000, true)?;
    log.append(1, 0, second)?;
    log.synced(1, length(second)?, 3_000, false)?;
    log.synced(1, length(second)?, 4_000, true)?;
    log.append(2, 0, third)?;
    log.synced(2, length(third)?, 4_000, false)?;
    let mut taken = base(2, 3_500, 2, (2, length(third)?));
    taken.files = vec![BaseFile {
        digest: store(&backup, &root.join("state-2"), 3)?,
        length: 3,
        modified: 1,
        path: "snapshots/2.snapshot".into(),
    }];
    backup.finish(&taken)?;
    Ok(root)
}

fn restore(root: &Path, at: Option<u64>, target: &Path) -> Result<u64, BackupError> {
    let backups = Backups::open(root)?;
    let backup = backups.only(None)?;
    let moment = backup.moment(at)?;
    backup.restore(&moment, target, GroupLogLimits::default())?;
    Ok(moment.time)
}

#[test]
fn a_restore_gives_the_last_moment_not_after_the_one_asked_for() -> TestResult {
    let root = two_bases("moments")?;
    let target = root.join("restored");
    for (at, time, held, log) in [
        (Some(1_000), 1_000, "1", vec!["a"]),
        (Some(1_999), 1_000, "1", vec!["a"]),
        (Some(2_000), 2_000, "1", vec!["a", "b"]),
        // The second base is there by then, but its log is not yet.
        (Some(3_999), 3_000, "1", vec!["a", "b", "c"]),
        (Some(4_000), 4_000, "2", vec!["d"]),
        (None, 4_000, "2", vec!["d"]),
    ] {
        assert_eq!(restore(&root, at, &target)?, time, "{at:?}");
        assert_eq!(records(&target.join("log"))?, log, "{at:?}");
        let state = target.join(format!("snapshots/{held}.snapshot"));
        let bytes: &[u8] = if held == "1" { b"one" } else { b"two" };
        assert_eq!(std::fs::read(state)?, bytes, "{at:?}");
        assert!(!target.join(RESTORING).exists());
        std::fs::remove_dir_all(&target)?;
    }
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_copy_that_did_not_end_is_no_moment_but_its_log_is_not_lost() -> TestResult {
    let root = fresh("unended")?;
    let one = segments(&root.join("source-a"), &[&["a"]])?;
    let two = segments(&root.join("source"), &[&["a", "b"], &["c"]])?;
    {
        let backup = BackupDirectory::open(&root, ID)?;
        let mut log = backup.log();
        log.append(0, 0, &two[0])?;
        log.synced(0, length(&one[0])?, 1_000, false)?;
        backup.finish(&base(1, 900, 0, (0, length(&one[0])?)))?;
        // The copy at 2000 ends at the first segment's end: the second, which
        // held `c` by then, did not follow.
        log.synced(0, length(&two[0])?, 2_000, true)?;
    }
    let target = root.join("restored");
    // At 2000 the node held more than `b`, so this is not that moment.
    assert_eq!(restore(&root, Some(2_000), &target)?, 1_000);
    assert_eq!(records(&target.join("log"))?, ["a"]);
    std::fs::remove_dir_all(&target)?;
    // All there is: the node as it was some time after 1000.
    assert_eq!(restore(&root, None, &target)?, 1_000);
    assert_eq!(records(&target.join("log"))?, ["a", "b"]);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_moment_before_the_first_base_is_refused_and_names_the_first_there_is() -> TestResult {
    let root = two_bases("early")?;
    let target = root.join("restored");
    let refused = restore(&root, Some(999), &target);
    assert!(
        matches!(refused, Err(BackupError::Before { first: 1_000 })),
        "{refused:?}"
    );
    assert!(!target.exists());
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_restore_never_walks_past_a_segment_that_was_not_copied_whole() -> TestResult {
    let root = two_bases("gap")?;
    let lines = root.join(ID).join("log/00000000000000000001.synced");
    let copied = root.join(ID).join("log/00000000000000000001.wfgl");
    // The node dropped the second segment before it was copied to its end.
    std::fs::remove_file(&lines)?;
    {
        let backup = BackupDirectory::open(&root, ID)?;
        let mut log = backup.log();
        let whole = length(&std::fs::read(&copied)?)?;
        log.synced(1, whole, 3_000, false)?;
    }
    std::fs::remove_file(root.join(ID).join("bases/00000000000000000002.base"))?;
    let target = root.join("restored");
    assert_eq!(restore(&root, None, &target)?, 3_000);
    assert_eq!(records(&target.join("log"))?, ["a", "b", "c"]);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn damage_is_refused_and_leaves_no_data_directory_a_node_opens() -> TestResult {
    for (tag, name, at) in [
        ("file", "files", None),
        ("log", "log/00000000000000000002.wfgl", None),
        ("earlier-log", "log/00000000000000000000.wfgl", Some(3_000)),
    ] {
        let root = two_bases(tag)?;
        let mut path = root.join(ID).join(name);
        if path.is_dir() {
            for entry in std::fs::read_dir(&path)? {
                std::fs::write(entry?.path(), b"tow")?;
            }
        } else {
            let mut bytes = std::fs::read(&path)?;
            *bytes.last_mut().ok_or("an empty segment")? ^= 1;
            std::fs::write(&path, bytes)?;
        }
        path = root.join("restored");
        let refused = restore(&root, at, &path);
        assert!(
            matches!(refused, Err(BackupError::Damaged(_))),
            "{tag}: {refused:?}"
        );
        assert!(path.join(RESTORING).exists(), "{tag}");
        std::fs::remove_dir_all(root)?;
    }
    Ok(())
}

#[test]
fn a_directory_in_use_is_refused_and_an_empty_one_is_filled() -> TestResult {
    let root = two_bases("target")?;
    let target = root.join("restored");
    std::fs::create_dir(&target)?;
    std::fs::write(target.join("log"), b"mine")?;
    let refused = restore(&root, None, &target);
    assert!(
        matches!(refused, Err(BackupError::Refused(_))),
        "{refused:?}"
    );
    assert_eq!(std::fs::read(target.join("log"))?, b"mine");
    std::fs::remove_file(target.join("log"))?;
    // What a new ext4 volume holds.
    std::fs::create_dir(target.join("lost+found"))?;
    restore(&root, None, &target)?;
    assert_eq!(records(&target.join("log"))?, ["d"]);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_list_that_leaves_the_data_directory_is_refused() -> TestResult {
    for path in ["../outside", "/etc/outside", "cold/../../outside", ""] {
        let root = two_bases("path")?;
        let backup = BackupDirectory::open(&root, ID)?;
        let mut bases = backup.bases()?;
        let mut last = bases.pop().ok_or("a base")?;
        for file in &mut last.files {
            path.clone_into(&mut file.path);
        }
        last.snapshot = 9;
        last.taken = 9_000;
        let refused = backup.finish(&last);
        assert!(refused.is_err(), "{path:?} was written");
        std::fs::remove_dir_all(root)?;
    }
    Ok(())
}

#[test]
fn with_several_nodes_backed_up_the_one_meant_is_named() -> TestResult {
    let root = two_bases("several")?;
    let other = "0193e1a0-0000-7000-8000-000000000002";
    drop(BackupDirectory::open(&root, other)?);
    let backups = Backups::open(&root)?;
    assert_eq!(backups.ids(), [ID, other]);
    let refused = backups.only(None).map(|_| ());
    assert!(
        matches!(refused, Err(BackupError::Refused(_))),
        "{refused:?}"
    );
    assert_eq!(backups.only(Some(ID))?.bases().len(), 2);
    // One with no base yet has no moment.
    let none = backups.only(Some(other))?.moment(None);
    assert!(matches!(none, Err(BackupError::Refused(_))), "{none:?}");
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_backup_is_read_while_its_node_deletes_the_oldest_of_it() -> TestResult {
    let root = fresh("live")?;
    let backup = BackupDirectory::open(&root, ID)?;
    let mut log = backup.log();
    let mut add = |segment: u64| -> TestResult {
        log.append(segment, 0, b"log")?;
        log.synced(segment, 3, segment, false)?;
        log.synced(segment, 3, segment, true)?;
        backup.finish(&base(segment, segment, segment, (segment, 3)))?;
        Ok(())
    };
    for segment in 1..20 {
        add(segment)?;
    }
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| -> TestResult {
        let reader = scope.spawn(|| {
            let mut read = 0_u32;
            while !done.load(std::sync::atomic::Ordering::Acquire) {
                let held = Backups::open(&root).and_then(|backups| backups.only(None));
                match held.and_then(|backup| backup.moment(None)) {
                    Ok(_) => read += 1,
                    Err(error) => return Err(format!("after {read} reads: {error}")),
                }
            }
            Ok(read)
        });
        let written = (20..60).try_for_each(|segment| {
            add(segment)?;
            backup.prune(segment - 10)?;
            Ok(())
        });
        done.store(true, std::sync::atomic::Ordering::Release);
        let read = reader.join().map_err(|_| "the reader panicked")??;
        assert!(read > 0);
        written
    })?;
    std::fs::remove_dir_all(root)?;
    Ok(())
}
