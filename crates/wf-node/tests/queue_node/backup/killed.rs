//! A node killed while it backs itself up, bases included: what is in the
//! backup restores to a node with every Flow acknowledged by the moment it
//! names, and the next node goes on with the same backup.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use wf_node::composition::{BackupConfig, QueueNode};

use super::super::{TestResult, claim, complete, completion, create};
use super::{backup, busy, now, open_with, places, to};

const CHILD: &str = "WF_QUEUE_NODE_BACKUP_CHILD_PATH";
const ROUND: &str = "WF_QUEUE_NODE_BACKUP_CHILD_ROUND";

/// Creates and completes Flows forever, saying which are acknowledged and
/// when, with a base due all the time.
fn child(root: &Path, round: &str) -> TestResult {
    let often = BackupConfig {
        sync: Duration::from_millis(2),
        base_every: Duration::from_millis(1),
        keep: Duration::from_millis(500),
        ..to(&root.join("backups"))
    };
    let node = QueueNode::open_backed_up(&root.join("data"), busy(), often)?;
    let mut stdout = std::io::stdout().lock();
    for batch in 0_u64.. {
        let ids: Vec<String> = (0..20)
            .map(|index| format!("{round}-{batch}-{index}"))
            .collect();
        let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        assert!(create(&node, &refs)?.iter().all(Result::is_ok));
        writeln!(stdout, "ACK {} {}", now()?, ids.join(" "))?;
        stdout.flush()?;
        let jobs = claim(&node, 10)?;
        complete(&node, jobs.iter().map(completion).collect())?;
    }
    Ok(())
}

#[test]
fn backup_child() -> TestResult {
    match (std::env::var_os(CHILD), std::env::var(ROUND)) {
        (Some(path), Ok(round)) => child(Path::new(&path), &round),
        _ => Ok(()),
    }
}

/// Runs a node until it acknowledged `batches`, and in the first round until it
/// backed something up, and kills it; adds each batch's Flows and when they were
/// acknowledged.
fn killed_after(
    batches: usize,
    (root, round): (&Path, usize),
    acknowledged: &mut HashMap<String, u64>,
) -> TestResult {
    let mut process = Command::new(std::env::current_exe()?)
        .args(["--exact", "backup::killed::backup_child"])
        .args(["--nocapture", "--test-threads=1"])
        .env(CHILD, root)
        .env(ROUND, format!("r{round}"))
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()?;
    let stdout = process.stdout.take().ok_or("child stdout")?;
    let mut seen = 0;
    for line in BufReader::new(stdout).lines() {
        let line = line?;
        let Some((at, ids)) = line
            .strip_prefix("ACK ")
            .and_then(|line| line.split_once(' '))
        else {
            continue;
        };
        let at = at.parse()?;
        acknowledged.extend(ids.split(' ').map(|id| (id.to_owned(), at)));
        seen += 1;
        // From the first base on there is always one, whenever it is killed.
        let waits =
            round == 0 && !backup(&root.join("backups")).is_ok_and(|b| b.moment(None).is_ok());
        if seen >= batches && !waits {
            break;
        }
    }
    process.kill()?;
    process.wait()?;
    assert!(seen >= batches, "the child stopped early");
    Ok(())
}

#[test]
fn a_node_killed_at_any_point_leaves_a_backup_that_restores() -> TestResult {
    let (_, backups, root) = places("backup-killed")?;
    let mut acknowledged = HashMap::new();
    let mut ids = Vec::new();
    for (round, batches) in [40, 7, 90, 23, 61].into_iter().enumerate() {
        killed_after(batches, (&root, round), &mut acknowledged)?;
        let held = backup(&backups)?;
        for base in held.bases() {
            assert!(
                held.range(base).is_some(),
                "base {} is no moment",
                base.snapshot
            );
            ids.push(base.id.clone());
        }
        let moment = held
            .moment(None)
            .map_err(|error| format!("round {round}: {error}"))?;
        let target = root.join(format!("restored-{round}"));
        held.restore(&moment, &target, busy().log)?;
        let node = open_with(&target, busy())?;
        let expected: Vec<&str> = acknowledged
            .iter()
            .filter(|(_, at)| **at < moment.time)
            .map(|(id, _)| id.as_str())
            .collect();
        assert!(!expected.is_empty(), "round {round} backed nothing up");
        let missing = create(&node, &expected)?;
        let missing = missing.iter().filter(|outcome| outcome.is_ok()).count();
        assert_eq!(missing, 0, "of {} Flows in round {round}", expected.len());
        drop(node);
        std::fs::remove_dir_all(target)?;
    }
    ids.dedup();
    assert_eq!(ids.len(), 1, "a killed node goes on with its backup");
    std::fs::remove_dir_all(root)?;
    Ok(())
}
