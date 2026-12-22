//! The writer's side: a node goes on where its backup ends, whatever a crash
//! left, and what no base needs any more goes.

use std::path::Path;

use wf_storage::backup::{BackupDirectory, BackupError, BaseFile, Tail};

use super::{ID, TestResult, base, fresh, length, segments, store};

fn names(directory: &Path) -> TestResult<Vec<String>> {
    let mut names = std::fs::read_dir(directory)?
        .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
        .collect::<TestResult<Vec<_>>>()?;
    names.sort();
    Ok(names)
}

fn file(digest: &str, length: u64, path: &str) -> BaseFile {
    BaseFile {
        digest: digest.to_owned(),
        length,
        modified: 7,
        path: path.to_owned(),
    }
}

#[test]
fn a_backup_directory_that_is_not_there_is_an_error_not_a_new_directory() -> TestResult {
    let root = fresh("missing")?.join("not-mounted");
    let refused = BackupDirectory::open(&root, ID);
    assert!(matches!(refused, Err(BackupError::Io(_))), "{refused:?}");
    assert!(!root.exists());
    Ok(())
}

#[test]
fn one_node_at_a_time_writes_an_id_s_backup() -> TestResult {
    let root = fresh("lock")?;
    let first = BackupDirectory::open(&root, ID)?;
    let second = BackupDirectory::open(&root, ID);
    assert!(matches!(second, Err(BackupError::Held)), "{second:?}");
    let other = BackupDirectory::open(&root, "0193e1a0-0000-7000-8000-000000000002")?;
    drop(first);
    drop(BackupDirectory::open(&root, ID)?);
    drop(other);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn the_log_goes_on_from_its_last_whole_line() -> TestResult {
    let root = fresh("tail")?;
    let parts = segments(&root.join("source"), &[&["a", "b"], &["c"]])?;
    let [first, second] = parts.as_slice() else {
        return Err("two segments".into());
    };
    {
        let backup = BackupDirectory::open(&root, ID)?;
        let mut log = backup.log();
        assert_eq!(log.tail()?, None);
        log.append(0, 0, first)?;
        log.synced(0, length(first)?, 1_000, true)?;
        log.append(1, 0, second)?;
        log.synced(1, length(second)?, 2_000, false)?;
        // Copied, but the crash came before its line.
        log.append(1, length(second)?, b"half a block")?;
    }
    let lines = root.join(ID).join("log/00000000000000000001.synced");
    let mut torn = std::fs::read(&lines)?;
    torn.extend_from_slice(b"3000 9");
    std::fs::write(&lines, torn)?;

    let backup = BackupDirectory::open(&root, ID)?;
    let mut log = backup.log();
    let tail = Tail {
        segment: 1,
        length: length(second)?,
        closed: false,
    };
    assert_eq!(log.tail()?, Some(tail));
    assert_eq!(log.read(1, 0, second.len())?, *second);
    // Both leftovers are gone, so what is written next stands alone.
    log.synced(1, length(second)?, 4_000, true)?;
    drop(backup);
    let copied = root.join(ID).join("log/00000000000000000001.wfgl");
    assert_eq!(std::fs::read(copied)?, *second);
    let text = std::fs::read_to_string(&lines)?;
    assert_eq!(text.lines().count(), 2, "{text}");
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_damaged_line_before_the_last_is_refused() -> TestResult {
    let root = fresh("line")?;
    {
        let backup = BackupDirectory::open(&root, ID)?;
        let mut log = backup.log();
        log.append(3, 0, b"0123456789")?;
        for (time, length) in [(1_000, 4), (2_000, 7), (3_000, 10)] {
            log.synced(3, length, time, false)?;
        }
    }
    let lines = root.join(ID).join("log/00000000000000000003.synced");
    let text = std::fs::read_to_string(&lines)?;
    std::fs::write(&lines, text.replacen("2000 7", "2000 8", 1))?;
    let backup = BackupDirectory::open(&root, ID)?;
    let mut log = backup.log();
    let tail = log.tail();
    assert!(matches!(tail, Err(BackupError::Damaged(_))), "{tail:?}");
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_file_is_kept_once_whatever_its_name_and_cut_at_the_length_asked_for() -> TestResult {
    let root = fresh("store")?;
    let source = root.join("grows");
    std::fs::write(&source, b"named and more")?;
    let backup = BackupDirectory::open(&root, ID)?;
    let digest = store(&backup, &source, 5)?;
    assert_eq!(digest.len(), 64);
    let kept = root.join(ID).join("files");
    assert_eq!(std::fs::read(kept.join(&digest))?, b"named");

    std::fs::write(root.join("again"), b"named")?;
    assert_eq!(store(&backup, &root.join("again"), 5)?, digest);
    assert_eq!(names(&kept)?, [digest]);

    // Shorter than its name says: not what the snapshot named.
    let short = backup.store(&source, 99, &mut || Ok(()));
    assert!(short.is_err());
    assert_eq!(names(&kept)?.len(), 1, "a failed copy was left");
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_long_copy_lets_other_work_in_between() -> TestResult {
    let root = fresh("between")?;
    let source = root.join("big");
    std::fs::write(&source, vec![7_u8; 20 * 1024 * 1024])?;
    let backup = BackupDirectory::open(&root, ID)?;
    let mut turns = 0;
    backup.store(&source, 20 * 1024 * 1024, &mut || {
        turns += 1;
        Ok(())
    })?;
    assert!(turns >= 2, "{turns} turns in 20 MiB");
    let stopped = backup.store(&source, 20 * 1024 * 1024, &mut || Err(BackupError::Stopped));
    assert!(matches!(stopped, Err(BackupError::Stopped)), "{stopped:?}");
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_base_exists_once_its_list_is_whole_and_reads_back() -> TestResult {
    let root = fresh("base")?;
    let source = root.join("snapshot");
    std::fs::write(&source, b"state")?;
    let backup = BackupDirectory::open(&root, ID)?;
    let digest = store(&backup, &source, 5)?;
    let mut taken = base(4, 1_000, 2, (2, 60));
    taken.files = vec![
        file(&digest, 5, "snapshots/00000000000000000004.snapshot"),
        file(&digest, 5, "cold/a name with spaces.cold"),
    ];
    backup.finish(&taken)?;
    assert_eq!(backup.bases()?, [taken.clone()]);
    drop(backup);

    let list = root.join(ID).join("bases/00000000000000000004.base");
    let text = std::fs::read_to_string(&list)?;
    assert!(text.starts_with("ferricstore2-base 1\n"), "{text}");
    let backup = BackupDirectory::open(&root, ID)?;
    assert_eq!(backup.bases()?, [taken]);
    std::fs::write(&list, text.replacen("taken 1000", "taken 1001", 1))?;
    let damaged = backup.bases();
    assert!(
        matches!(damaged, Err(BackupError::Damaged(_))),
        "{damaged:?}"
    );
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn what_no_kept_base_needs_goes() -> TestResult {
    let root = fresh("prune")?;
    let backup = BackupDirectory::open(&root, ID)?;
    let mut log = backup.log();
    let mut digests = Vec::new();
    for (index, bytes) in [b"old", b"mid", b"new"].iter().enumerate() {
        let source = root.join("source");
        std::fs::write(&source, bytes)?;
        digests.push(store(&backup, &source, 3)?);
        let segment = u64::try_from(index)?;
        log.append(segment, 0, b"log")?;
        log.synced(segment, 3, 1_000 * (segment + 1), true)?;
    }
    let shared = file(digests.last().ok_or("three")?, 3, "cold/shared");
    for (index, digest) in digests.iter().enumerate() {
        let at = u64::try_from(index)?;
        let mut taken = base(at + 1, 1_000 * (at + 1), at, (at, 3));
        taken.files = vec![file(digest, 3, "snapshots/one"), shared.clone()];
        backup.finish(&taken)?;
    }
    // A copy cut short before a crash belongs to no base.
    std::fs::write(root.join(ID).join("files/copying"), b"part")?;

    // The first base is needed for a moment just before the second one.
    backup.prune(1_999)?;
    assert_eq!(backup.bases()?.len(), 3);
    backup.prune(2_000)?;
    let left: Vec<u64> = backup.bases()?.iter().map(|base| base.snapshot).collect();
    assert_eq!(left, [2, 3]);
    let mut kept = digests.split_off(1);
    kept.sort();
    assert_eq!(names(&root.join(ID).join("files"))?, kept);
    assert_eq!(
        names(&root.join(ID).join("log"))?,
        [
            "00000000000000000001.synced",
            "00000000000000000001.wfgl",
            "00000000000000000002.synced",
            "00000000000000000002.wfgl",
        ]
    );
    // The newest base stays however old it is.
    backup.prune(u64::MAX)?;
    assert_eq!(backup.bases()?.len(), 1);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[cfg(unix)]
#[test]
fn only_the_owner_reads_a_backup() -> TestResult {
    use std::os::unix::fs::PermissionsExt;

    fn check(directory: &Path) -> TestResult {
        for entry in std::fs::read_dir(directory)? {
            let path = entry?.path();
            let mode = std::fs::metadata(&path)?.permissions().mode();
            assert_eq!(mode & 0o077, 0, "{} is {mode:o}", path.display());
            if path.is_dir() {
                check(&path)?;
            }
        }
        Ok(())
    }

    let root = fresh("modes")?;
    let source = root.join("source");
    std::fs::write(&source, b"secret")?;
    let backup = BackupDirectory::open(&root, ID)?;
    let mut log = backup.log();
    store(&backup, &source, 6)?;
    log.append(0, 0, b"log")?;
    log.synced(0, 3, 1, false)?;
    backup.finish(&base(1, 1, 0, (0, 3)))?;
    std::fs::remove_file(source)?;
    check(&root)?;
    std::fs::remove_dir_all(root)?;
    Ok(())
}
