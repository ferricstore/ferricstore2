//! A group member's backup (ADR-052): which entries of its log count at a
//! moment, which base leads there, and the committed entries found again in a
//! log that also holds what lost.

use std::path::{Path, PathBuf};

use wf_ports::consensus::log::{EntryBytes, EntryId};
use wf_storage::backup::{
    Backup, BackupDirectory, BackupError, Backups, Base, MemberBase, RESTORING, Reach,
};
use wf_storage::log::{DirectoryStorage, EntryLog, GroupLogLimits};

use super::{ID, TestResult, base, fresh, length, store};

fn id(term: u64, index: u64) -> EntryId {
    EntryId {
        term,
        node: 1,
        index,
    }
}

fn append(log: &EntryLog, entries: &[(u64, u64, &str)]) -> TestResult {
    let entries = entries
        .iter()
        .map(|(term, index, bytes)| (id(*term, *index), EntryBytes::from_slice(bytes.as_bytes())))
        .collect();
    let (done, waited) = std::sync::mpsc::channel();
    log.append(
        entries,
        Box::new(move |outcome| {
            // The test may have stopped waiting.
            let _told = done.send(outcome);
        }),
    )?;
    Ok(waited.recv()??)
}

/// The bytes of the log's only segment, up to where it is durable.
fn copied(log: &EntryLog, directory: &Path) -> TestResult<Vec<u8>> {
    log.settle()?;
    let (segment, end) = log.group_log().durable_end();
    assert_eq!(segment, 0, "one segment");
    let bytes = std::fs::read(DirectoryStorage::open(directory)?.segment_path(segment))?;
    Ok(bytes
        .get(..usize::try_from(end)?)
        .ok_or("a short segment")?
        .to_vec())
}

/// A base of member 2 whose snapshot holds the entries up to `entry`.
fn member(number: u64, entry: u64, ready: (u64, u64)) -> Base {
    Base {
        member: Some(MemberBase { id: 2, entry }),
        ..base(number, 900, 0, ready)
    }
}

fn entries(backup: &Backup, at: Option<u64>) -> TestResult<Vec<String>> {
    let moment = backup.moment(at)?;
    let mut read = Vec::new();
    backup.entries(&moment, GroupLogLimits::default(), &mut |bytes| {
        read.push(String::from_utf8_lossy(bytes).into_owned());
        Ok(())
    })?;
    Ok(read)
}

fn opened(root: &Path) -> TestResult<Backup> {
    Ok(Backups::open(root)?.only(None)?)
}

/// A backup of member 2 whose log took entries 1 to 4 in term 1, lost 3 and 4
/// to a leader of term 2, and went on to 5: at 1000 it held the first four and
/// had applied two, at 2000 it had applied four, and at 3000 all five.
fn overwritten(tag: &str) -> TestResult<(PathBuf, u64)> {
    let root = fresh(tag)?;
    let source = root.join("source");
    let log = EntryLog::open(&source, GroupLogLimits::default())?;
    append(&log, &[(1, 1, "a"), (1, 2, "b")])?;
    append(&log, &[(1, 3, "lost"), (1, 4, "lost too")])?;
    let first = copied(&log, &source)?;
    log.truncate_after(Some(2))?;
    log.save_vote(b"vote")?;
    append(&log, &[(2, 3, "c"), (2, 4, "d")])?;
    append(&log, &[(2, 5, "e")])?;
    let all = copied(&log, &source)?;
    drop(log);

    let backup = BackupDirectory::open(&root, ID)?;
    let mut to = backup.log();
    let mut reached = |bytes: &[u8], time, applied| -> TestResult {
        to.append(0, 0, bytes)?;
        to.reached(0, length(bytes)?, time, Reach { from: 0, applied })?;
        Ok(())
    };
    reached(&first, 1_000, 2)?;
    reached(&all, 2_000, 4)?;
    reached(&all, 3_000, 5)?;
    backup.finish(&member(1, 0, (0, 0)))?;
    Ok((root, length(&all)?))
}

#[test]
fn a_moment_holds_the_entries_committed_by_then_and_not_what_lost() -> TestResult {
    let (root, _) = overwritten("member-moments")?;
    let backup = opened(&root)?;
    assert_eq!(entries(&backup, Some(1_000))?, ["a", "b"]);
    assert_eq!(entries(&backup, Some(2_999))?, ["a", "b", "c", "d"]);
    assert_eq!(entries(&backup, None)?, ["a", "b", "c", "d", "e"]);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_member_gives_the_entries_after_its_snapshot() -> TestResult {
    let (root, end) = overwritten("member-after")?;
    BackupDirectory::open(&root, ID)?.finish(&member(2, 3, (0, end)))?;
    let backup = opened(&root)?;
    // The second base's snapshot holds entries 1 to 3.
    assert_eq!(entries(&backup, None)?, ["d", "e"]);
    // It holds more than the member had applied at 1000, so the first serves.
    assert_eq!(entries(&backup, Some(1_000))?, ["a", "b"]);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// Entries 1 and 2, then a snapshot installed at 9, whose entries never were
/// in the log, then entry 10.
#[test]
fn a_base_from_before_a_gap_does_not_lead_past_it() -> TestResult {
    let root = fresh("member-gap")?;
    let source = root.join("source");
    let log = EntryLog::open(&source, GroupLogLimits::default())?;
    assert_eq!(log.goes_on_from(), 0);
    append(&log, &[(1, 1, "a"), (1, 2, "b")])?;
    let before = copied(&log, &source)?;
    log.purge(id(1, 1))?;
    assert_eq!(log.goes_on_from(), 0, "an entry the log had is no gap");
    log.purge(id(3, 9))?;
    assert_eq!(log.goes_on_from(), 9);
    append(&log, &[(3, 10, "j")])?;
    let after = copied(&log, &source)?;
    drop(log);
    let log = EntryLog::open(&source, GroupLogLimits::default())?;
    assert_eq!(log.goes_on_from(), 9, "known after a restart");
    drop(log);

    let backup = BackupDirectory::open(&root, ID)?;
    let mut to = backup.log();
    to.append(0, 0, &after)?;
    let reach = |from, applied| Reach { from, applied };
    to.reached(0, length(&before)?, 1_000, reach(0, 2))?;
    assert_eq!(to.goes_on_from(0)?, 0);
    to.reached(0, length(&after)?, 2_000, reach(9, 10))?;
    assert_eq!(to.goes_on_from(0)?, 9, "for a log that lost its gap");
    assert_eq!(to.goes_on_from(1)?, 0);
    backup.finish(&member(1, 0, (0, 0)))?;
    drop(backup);
    let backup = opened(&root)?;
    let [only] = backup.bases() else {
        return Err("one base".into());
    };
    assert_eq!(backup.range(only), Some((1_000, 1_000)));
    assert_eq!(entries(&backup, Some(2_500))?, ["a", "b"]);
    assert_eq!(entries(&backup, None)?, ["a", "b"]);

    let second = member(2, 9, (0, length(&after)?));
    BackupDirectory::open(&root, ID)?.finish(&second)?;
    let backup = opened(&root)?;
    assert_eq!(entries(&backup, Some(2_500))?, ["j"]);
    assert_eq!(entries(&backup, Some(1_999))?, ["a", "b"]);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn an_entry_that_is_not_in_the_log_is_damage() -> TestResult {
    let (root, end) = overwritten("member-missing")?;
    let backup = BackupDirectory::open(&root, ID)?;
    let mut log = backup.log();
    log.tail()?;
    let reach = Reach {
        from: 0,
        applied: 6,
    };
    log.reached(0, end, 4_000, reach)?;
    drop(backup);
    let backup = opened(&root)?;
    let moment = backup.moment(None)?;
    let refused = backup.entries(&moment, GroupLogLimits::default(), &mut |_| Ok(()));
    assert!(
        matches!(&refused, Err(BackupError::Damaged(what)) if what.contains("entry 6")),
        "{refused:?}"
    );
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_members_restore_stays_marked_until_its_caller_ends_it() -> TestResult {
    let (root, end) = overwritten("member-restore")?;
    std::fs::write(root.join("snapshot"), b"state")?;
    let backup = BackupDirectory::open(&root, ID)?;
    let mut taken = member(2, 3, (0, end));
    taken.files = vec![wf_storage::backup::BaseFile {
        digest: store(&backup, &root.join("snapshot"), 5)?,
        length: 5,
        modified: 1,
        path: "group-snapshots/3.gsnap".into(),
    }];
    backup.finish(&taken)?;
    drop(backup);
    let backup = opened(&root)?;
    let target = root.join("restored");
    let moment = backup.moment(None)?;
    assert_eq!(
        (moment.base.member, moment.applied),
        (taken.member, Some(5))
    );
    let restoring = backup
        .restore(&moment, &target, GroupLogLimits::default())?
        .ok_or("a member's restore is not whole yet")?;
    assert_eq!(restoring.data(), target);
    assert!(target.join(RESTORING).exists());
    assert_eq!(
        std::fs::read(target.join("group-snapshots/3.gsnap"))?,
        b"state"
    );
    assert!(
        !target.join("group").exists(),
        "its log stays in the backup"
    );
    restoring.finish()?;
    assert!(!target.join(RESTORING).exists());
    assert!(!target.join("group-snapshots").exists());
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// Bases go by the moments they serve: one that serves none, as its member
/// skipped entries right after it, neither replaces the one before it nor
/// keeps the ones after it from doing so.
#[test]
fn pruning_counts_the_moments_a_base_serves() -> TestResult {
    let (root, end) = overwritten("member-prune")?;
    let backup = BackupDirectory::open(&root, ID)?;
    let mut log = backup.log();
    log.tail()?;
    let reach = Reach {
        from: 9,
        applied: 9,
    };
    backup.finish(&member(2, 6, (0, end)))?;
    log.reached(0, end, 4_000, reach)?;
    let left = || -> TestResult<Vec<u64>> {
        Ok(backup.bases()?.iter().map(|base| base.snapshot).collect())
    };
    backup.prune(4_000)?;
    assert_eq!(left()?, [1, 2], "the second serves nothing");
    backup.finish(&member(3, 9, (0, end)))?;
    backup.prune(3_999)?;
    assert_eq!(left()?, [1, 2, 3], "nothing before 4000 but by the first");
    backup.prune(4_000)?;
    assert_eq!(left()?, [3]);
    std::fs::remove_dir_all(root)?;
    Ok(())
}
