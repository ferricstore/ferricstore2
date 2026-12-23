//! The writer's side: a node goes on where its backup ends, whatever a crash
//! left, and what no base needs any more goes.

use std::path::Path;

use wf_storage::backup::{BackupDirectory, BackupError, Backups, BaseFile, Tail};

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
        log.synced(segment, 3, 1_000 * (segment + 1), false)?;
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

#[test]
fn corrupted_newline_terminated_last_line_is_damaged() -> TestResult {
    let root = fresh("bad-last-line")?;
    {
        let backup = BackupDirectory::open(&root, ID)?;
        let mut log = backup.log();
        log.append(0, 0, b"0123456789")?;
        log.synced(0, 5, 1_000, false)?;
        log.synced(0, 10, 2_000, false)?;
    }
    let lines = root.join(ID).join("log/00000000000000000000.synced");
    let text = std::fs::read_to_string(&lines)?;
    // Corrupt the CRC of the final newline-terminated line.
    std::fs::write(&lines, text.replacen("2000 10", "2000 11", 1))?;

    let backup = BackupDirectory::open(&root, ID)?;
    let mut log = backup.log();
    let tail = log.tail();
    assert!(matches!(tail, Err(BackupError::Damaged(_))), "{tail:?}");
    let opened = Backups::open(&root)?.only(None);
    assert!(matches!(opened, Err(BackupError::Damaged(_))), "{opened:?}");
    drop(backup);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn damaged_closed_earlier_segment_and_invariant_violations_are_refused() -> TestResult {
    let root = fresh("bad-earlier-line")?;
    {
        let backup = BackupDirectory::open(&root, ID)?;
        let mut log = backup.log();
        log.append(0, 0, b"0123456789")?;
        log.synced(0, 10, 1_000, true)?;
        log.append(1, 0, b"abc")?;
        log.synced(1, 3, 2_000, false)?;
    }
    let seg0 = root.join(ID).join("log/00000000000000000000.synced");
    let orig = std::fs::read(&seg0)?;
    let orig_text = std::str::from_utf8(&orig)?;

    // Corrupted newline-terminated last line on a closed earlier segment is damaged.
    std::fs::write(&seg0, orig_text.replacen("1000 10", "1000 11", 1))?;
    assert!(matches!(
        Backups::open(&root)?.only(None),
        Err(BackupError::Damaged(_))
    ));

    // Torn tail on an earlier (non-highest) segment is damaged.
    let mut torn = orig.clone();
    torn.extend_from_slice(b"1500 10");
    std::fs::write(&seg0, torn)?;
    assert!(matches!(
        Backups::open(&root)?.only(None),
        Err(BackupError::Damaged(_))
    ));
    {
        let backup = BackupDirectory::open(&root, ID)?;
        let log = backup.log();
        assert!(matches!(log.unbroken_from(1), Err(BackupError::Damaged(_))));
    }

    // A valid line after a closed line violates ordering invariants.
    let extra = "1500 10 open";
    let extra_crc = crc32fast::hash(extra.as_bytes());
    let mut after_closed = orig.clone();
    after_closed.extend_from_slice(format!("{extra} {extra_crc:08x}\n").as_bytes());
    std::fs::write(&seg0, after_closed)?;
    assert!(matches!(
        Backups::open(&root)?.only(None),
        Err(BackupError::Damaged(_))
    ));

    // Decreasing length across lines violates ordering invariants.
    let first = "1000 10 open";
    let first_crc = crc32fast::hash(first.as_bytes());
    let second = "1500 5 open";
    let second_crc = crc32fast::hash(second.as_bytes());
    std::fs::write(
        seg0,
        format!("{first} {first_crc:08x}\n{second} {second_crc:08x}\n"),
    )?;
    assert!(matches!(
        Backups::open(&root)?.only(None),
        Err(BackupError::Damaged(_))
    ));

    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn orphan_synced_is_cleaned_by_tail_and_unbroken_from_checks_segment() -> TestResult {
    let root = fresh("orphan-synced")?;
    let log_dir = root.join(ID).join("log");
    {
        let backup = BackupDirectory::open(&root, ID)?;
        let mut log = backup.log();
        log.append(0, 0, b"first")?;
        log.synced(0, 5, 1_000, true)?;
        log.append(1, 0, b"second")?;
        log.synced(1, 6, 2_000, false)?;
    }
    // Simulate a missing segment with leftover .synced and a trailing orphan.
    std::fs::remove_file(log_dir.join("00000000000000000000.wfgl"))?;
    let orphan = log_dir.join("00000000000000000005.synced");
    std::fs::copy(log_dir.join("00000000000000000001.synced"), &orphan)?;

    let backup = BackupDirectory::open(&root, ID)?;
    let mut log = backup.log();
    assert_eq!(log.unbroken_from(1)?, 1);
    let tail = log.tail()?;
    assert_eq!(
        tail,
        Some(Tail {
            segment: 1,
            length: 6,
            closed: false,
        })
    );
    assert!(!log_dir.join("00000000000000000000.synced").exists());
    assert!(!orphan.exists());
    drop(backup);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn prune_uses_earliest_open_moment_and_never_leaves_retention_hole() -> TestResult {
    let root = fresh("prune-hole")?;
    let backup = BackupDirectory::open(&root, ID)?;
    let mut log = backup.log();
    // Base 1: open at 1_000, closed at 2_000.
    log.append(0, 0, b"log0")?;
    log.synced(0, 4, 1_000, false)?;
    log.synced(0, 4, 2_000, true)?;
    backup.finish(&base(1, 1_000, 0, (0, 4)))?;
    // Base 2: taken at 1_800, but its first open moment is 2_500.
    log.append(1, 0, b"log1")?;
    log.synced(1, 4, 2_500, false)?;
    log.synced(1, 4, 2_600, true)?;
    backup.finish(&base(2, 1_800, 1, (1, 4)))?;
    // Base 3: only a closed line (no open moment yet).
    log.append(2, 0, b"log2")?;
    log.synced(2, 4, 3_000, true)?;
    backup.finish(&base(3, 2_800, 2, (2, 4)))?;

    // At from = 2_000, base 2's taken (1_800) <= 2_000, yet its earliest
    // restorable open moment is 2_500 > 2_000, so base 1 must stay.
    backup.prune(2_000)?;
    let kept: Vec<u64> = backup.bases()?.iter().map(|b| b.snapshot).collect();
    assert_eq!(kept, [1, 2, 3]);

    // At from = 2_500, base 2 covers from, so base 1 goes; base 3 has no
    // restorable open moment, so base 2 must stay even at u64::MAX.
    backup.prune(u64::MAX)?;
    let kept: Vec<u64> = backup.bases()?.iter().map(|b| b.snapshot).collect();
    assert_eq!(kept, [2, 3]);
    drop(backup);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn sweep_orphans_removes_unreferenced_files_and_temp_bases() -> TestResult {
    let root = fresh("sweep-orphans")?;
    let backup = BackupDirectory::open(&root, ID)?;
    let kept_src = root.join("kept");
    let orphan_src = root.join("orphan");
    std::fs::write(&kept_src, b"keep-me")?;
    std::fs::write(&orphan_src, b"drop-me")?;
    let kept_digest = store(&backup, &kept_src, 7)?;
    let orphan_digest = store(&backup, &orphan_src, 7)?;
    let mut taken = base(1, 1_000, 0, (0, 0));
    taken.files = vec![file(&kept_digest, 7, "snapshots/1.snapshot")];
    backup.finish(&taken)?;

    let files_dir = root.join(ID).join("files");
    let bases_dir = root.join(ID).join("bases");
    std::fs::write(files_dir.join("copying"), b"half")?;
    std::fs::write(bases_dir.join("00000000000000000002.base.tmp"), b"half")?;

    backup.sweep_orphans()?;
    assert_eq!(names(&files_dir)?, [kept_digest]);
    assert!(!files_dir.join(orphan_digest).exists());
    assert_eq!(names(&bases_dir)?, ["00000000000000000001.base"]);
    drop(backup);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn read_into_and_invalid_open_id_behave_as_specified() -> TestResult {
    let root = fresh("read-into-and-id")?;
    for bad in ["", "../escape", "bad/id", "not hex"] {
        let refused = BackupDirectory::open(&root, bad);
        assert!(
            matches!(refused, Err(BackupError::Refused(_))),
            "{bad:?}: {refused:?}"
        );
    }
    let backup = BackupDirectory::open(&root, ID)?;
    let mut log = backup.log();
    log.append(0, 0, b"abcdefghij")?;
    log.synced(0, 10, 1_000, false)?;
    let mut buf = [0_u8; 4];
    log.read_into(0, 3, &mut buf)?;
    assert_eq!(&buf, b"defg");
    let past_eof = log.read_into(0, 8, &mut buf);
    assert!(matches!(past_eof, Err(BackupError::Io(_))), "{past_eof:?}");
    drop(backup);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn trailing_garbage_after_closed_line_is_damaged() -> TestResult {
    let root = fresh("trailing-after-closed")?;
    {
        let backup = BackupDirectory::open(&root, ID)?;
        let mut log = backup.log();
        log.append(0, 0, b"0123456789")?;
        log.synced(0, 10, 1_000, true)?;
    }
    let lines = root.join(ID).join("log/00000000000000000000.synced");
    let mut bytes = std::fs::read(&lines)?;
    // Unterminated trailing bytes on the highest segment after a closed line.
    bytes.extend_from_slice(b"2000 10 open");
    std::fs::write(&lines, bytes)?;

    let backup = BackupDirectory::open(&root, ID)?;
    let mut log = backup.log();
    let tail = log.tail();
    assert!(matches!(tail, Err(BackupError::Damaged(_))), "{tail:?}");
    let opened = Backups::open(&root)?.only(None);
    assert!(matches!(opened, Err(BackupError::Damaged(_))), "{opened:?}");
    drop(backup);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn closed_length_reports_open_closed_missing_and_damaged_segments() -> TestResult {
    let root = fresh("closed-length")?;
    let backup = BackupDirectory::open(&root, ID)?;
    let mut log = backup.log();
    assert_eq!(log.closed_length(99)?, None);

    log.append(0, 0, b"0123456789")?;
    log.synced(0, 10, 1_000, false)?;
    assert_eq!(log.closed_length(0)?, None);

    log.synced(0, 10, 2_000, true)?;
    assert_eq!(log.closed_length(0)?, Some(10));

    // Truncated .wfgl below the closed line's length is Damaged.
    let seg0 = root.join(ID).join("log/00000000000000000000.wfgl");
    std::fs::write(&seg0, b"0123")?;
    let truncated = log.closed_length(0);
    assert!(
        matches!(truncated, Err(BackupError::Damaged(_))),
        "{truncated:?}"
    );

    // Missing .wfgl for a closed .synced is also Damaged.
    std::fs::remove_file(&seg0)?;
    let missing = log.closed_length(0);
    assert!(
        matches!(missing, Err(BackupError::Damaged(_))),
        "{missing:?}"
    );

    drop(backup);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn store_into_reuses_grow_only_buffer_across_varying_file_sizes() -> TestResult {
    let root = fresh("store-into")?;
    let first_large = vec![0x5A_u8; 128 * 1024];
    let small_bytes = b"small-payload-16";
    let second_large = vec![0xA5_u8; 128 * 1024];
    let big_path = root.join("big");
    let small_path = root.join("small");
    let big2_path = root.join("big2");
    std::fs::write(&big_path, &first_large)?;
    std::fs::write(&small_path, small_bytes)?;
    std::fs::write(&big2_path, &second_large)?;

    let backup = BackupDirectory::open(&root, ID)?;
    let mut buffer = Vec::new();
    let d1 = backup.store_into(
        &big_path,
        length(&first_large)?,
        &mut buffer,
        &mut || Ok(()),
    )?;
    let cap = buffer.capacity();
    let ptr = buffer.as_ptr();
    assert!(cap >= first_large.len());

    let d2 = backup.store_into(&small_path, length(small_bytes)?, &mut buffer, &mut || {
        Ok(())
    })?;
    assert_eq!(buffer.capacity(), cap);
    assert_eq!(buffer.as_ptr(), ptr);
    assert_eq!(buffer.len(), first_large.len());

    let d3 = backup.store_into(&big2_path, length(&second_large)?, &mut buffer, &mut || {
        Ok(())
    })?;
    assert_eq!(buffer.as_ptr(), ptr);

    let files = root.join(ID).join("files");
    assert_eq!(std::fs::read(files.join(d1))?, first_large);
    assert_eq!(std::fs::read(files.join(d2))?, small_bytes);
    assert_eq!(std::fs::read(files.join(d3))?, second_large);
    drop(backup);
    std::fs::remove_dir_all(root)?;
    Ok(())
}
