//! A backup directory that is missing, or gone for long: the node serves on,
//! keeps a bounded part of its log for it, and backs up again by itself.

use wf_node::composition::QueueNode;

use super::super::TestResult;
use super::{backup, busy, get, places, reached, restored, segments, soon, to, work};

#[test]
fn a_node_serves_without_its_backup_directory_and_uses_it_once_it_is_there() -> TestResult {
    let (data, backups, root) = places("backup-missing")?;
    std::fs::remove_dir(&backups)?;
    let node = QueueNode::open_backed_up(&data, busy(), to(&backups))?;
    work(&node, "early-", 60)?;
    assert!(!backups.exists(), "a missing backup directory was made");
    std::fs::create_dir(&backups)?;
    reached(&node, &backups)?;
    drop(node);
    let node = restored(&backups, None, &root.join("restored"))?;
    assert_eq!(super::records(&node, &["early-0".into()])?.len(), 1);
    drop(node);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn log_waits_for_a_backup_that_is_away_but_not_for_ever() -> TestResult {
    let (data, backups, root) = places("backup-away")?;
    let away = root.join("away");
    let node = QueueNode::open_backed_up(&data, busy(), to(&backups))?;
    work(&node, "a-", 30)?;
    let before = reached(&node, &backups)?;

    std::fs::rename(&backups, &away)?;
    let mut step = 0;
    let mut most = 0;
    while most < 12 {
        work(&node, &format!("b{step}-"), 60)?;
        step += 1;
        most = most.max(segments(&data)?.len());
        assert!(step < 200, "the log kept {most} segments at most");
    }
    // Back in time: it goes on where it ended, with no new base.
    std::fs::rename(&away, &backups)?;
    let after = reached(&node, &backups)?;
    assert_eq!(after.base.snapshot, before.base.snapshot);

    std::fs::rename(&backups, &away)?;
    soon("the node gives up on the backup", || {
        let held = segments(&data)?.len();
        assert!(held <= 40, "{held} segments are kept");
        most = most.max(held);
        work(&node, &format!("c{step}-"), 60)?;
        step += 1;
        Ok((most > 30 && segments(&data)?.len() < 8).then_some(()))
    })?;
    std::fs::rename(&away, &backups)?;
    let after = soon("a base after the gap", || {
        let moment = backup(&backups)?.moment(None)?;
        Ok((moment.base.snapshot != before.base.snapshot).then_some(moment))
    })?;
    drop(node);
    // The gap is a gap: the first base ends before it.
    let backup = backup(&backups)?;
    let first = backup.bases().first().ok_or("no base")?;
    let (_, end) = backup.range(first).ok_or("no moment")?;
    assert!(end < after.time);
    let last = format!("c{}-0", step - 1);
    let node = restored(&backups, None, &root.join("restored"))?;
    assert_ne!(
        get(&node, &last)?,
        wf_application::commands::flow::Term::Nil
    );
    drop(node);
    std::fs::remove_dir_all(root)?;
    Ok(())
}
