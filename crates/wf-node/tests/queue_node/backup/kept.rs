//! What a backup keeps: one history for each data directory's id, a base a
//! day, and the days asked for.

use std::time::Duration;

use wf_node::composition::{BackupConfig, QueueNode};
use wf_storage::backup::Backups;

use super::super::TestResult;
use super::{backup, busy, places, reached, restored, soon, to, work};

#[test]
fn a_node_goes_on_with_its_backup_after_a_restart() -> TestResult {
    let (data, backups, root) = places("backup-restart")?;
    for step in 0..3 {
        let node = QueueNode::open_backed_up(&data, busy(), to(&backups))?;
        work(&node, &format!("s{step}-"), 60)?;
        reached(&node, &backups)?;
    }
    let backup = backup(&backups)?;
    let [only] = backup.bases() else {
        return Err(format!("{} bases", backup.bases().len()).into());
    };
    // One base reaches from before the first restart to the last change.
    let (first, last) = backup.range(only).ok_or("no moment")?;
    assert!(first < last);
    let node = restored(&backups, None, &root.join("restored"))?;
    for step in 0..3 {
        assert_ne!(
            super::get(&node, &format!("s{step}-59"))?,
            wf_application::commands::flow::Term::Nil
        );
    }
    drop(node);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_restored_node_backs_itself_up_beside_the_first_one() -> TestResult {
    let (data, backups, root) = places("backup-restored-id")?;
    {
        let node = QueueNode::open_backed_up(&data, busy(), to(&backups))?;
        work(&node, "a-", 30)?;
        reached(&node, &backups)?;
    }
    let target = root.join("restored");
    drop(restored(&backups, None, &target)?);
    let node = QueueNode::open_backed_up(&target, busy(), to(&backups))?;
    let ids = soon("a second backup", || {
        let ids = Backups::open(&backups)?.ids().to_vec();
        Ok((ids.len() == 2).then_some(ids))
    })?;
    // Version 7 UUIDs: in the order they were made.
    assert!(
        ids.iter()
            .all(|id| id.len() == 36 && id.get(14..15) == Some("7"))
    );
    drop(node);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn an_older_copy_of_the_data_put_back_takes_a_new_id() -> TestResult {
    let (data, backups, root) = places("backup-older")?;
    {
        let node = QueueNode::open_backed_up(&data, busy(), to(&backups))?;
        work(&node, "a-", 30)?;
        reached(&node, &backups)?;
    }
    let copied = std::process::Command::new("cp")
        .arg("-R")
        .args([&data, &root.join("older")])
        .status()?;
    assert!(copied.success());
    {
        let node = QueueNode::open_backed_up(&data, busy(), to(&backups))?;
        work(&node, "b-", 60)?;
        reached(&node, &backups)?;
    }
    std::fs::remove_dir_all(&data)?;
    std::fs::rename(root.join("older"), &data)?;
    let first = backup(&backups)?.moment(None)?;
    {
        let node = QueueNode::open_backed_up(&data, busy(), to(&backups))?;
        work(&node, "c-", 60)?;
        soon("a new id's first base", || {
            let backups = Backups::open(&backups)?;
            let ids = backups.ids().to_vec();
            let new = ids.iter().find(|id| **id != first.base.id);
            let new = new.ok_or("one id")?;
            Ok(backups.only(Some(new))?.moment(None).ok())
        })?;
    }
    // What was backed up before is still there, whole.
    let kept = Backups::open(&backups)?.only(Some(&first.base.id))?;
    assert_eq!(kept.moment(None)?, first);
    kept.restore(&first, &root.join("restored"), busy().log)?;
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_base_is_taken_when_due_and_those_past_the_kept_time_go() -> TestResult {
    let (data, backups, root) = places("backup-bases")?;
    let often = BackupConfig {
        base_every: Duration::from_millis(300),
        keep: Duration::from_millis(900),
        ..to(&backups)
    };
    let node = QueueNode::open_backed_up(&data, busy(), often)?;
    let mut taken: Vec<u64> = Vec::new();
    let mut step = 0;
    while taken.len() < 8 {
        work(&node, &format!("s{step}-"), 6)?;
        step += 1;
        let Ok(backup) = backup(&backups) else {
            continue;
        };
        for base in backup.bases() {
            if !taken.contains(&base.snapshot) {
                taken.push(base.snapshot);
            }
        }
        let kept = backup.bases().len();
        assert!(kept <= 6, "{kept} bases are kept");
    }
    drop(node);
    // Every moment kept reaches on to the last one.
    let backup = backup(&backups)?;
    let last = backup.moment(None)?;
    let bases = backup.bases().to_vec();
    assert!(bases.len() > 1);
    for base in &bases {
        let (_, end) = backup.range(base).ok_or("no moment")?;
        assert_eq!(end, last.time, "base {} has a gap", base.snapshot);
    }
    let from_oldest = backup.range(&bases[0]).ok_or("no moment")?.0;
    drop(restored(&backups, Some(from_oldest), &root.join("oldest"))?);
    drop(restored(&backups, None, &root.join("newest"))?);
    std::fs::remove_dir_all(root)?;
    Ok(())
}
