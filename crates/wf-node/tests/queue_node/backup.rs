//! A node's backup (ADR-049): any moment since its first base opens again as
//! a node of its own, whatever the node deleted since; a backup that cannot
//! be written costs the node nothing but the backup.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use wf_application::commands::flow::{self, FlowService, Term};
use wf_node::composition::{BackupConfig, NodeError, QueueNode, QueueNodeConfig};
use wf_storage::backup::{Backup, Backups, Moment, RESTORING};
use wf_storage::log::GroupLogLimits;

use super::{TestResult, call, claim, complete, completion, create, directory, open_with};

mod faults;
mod kept;
mod killed;

/// Small segments and a snapshot every second one, so the node deletes its
/// log, stub files and cold files all the time.
fn busy() -> QueueNodeConfig {
    QueueNodeConfig {
        shards: 2,
        log: GroupLogLimits {
            max_segment_bytes: 8_192,
            ..QueueNodeConfig::default().log
        },
        snapshot_segments: 2,
        ..QueueNodeConfig::default()
    }
}

fn to(directory: &Path) -> BackupConfig {
    BackupConfig {
        directory: directory.to_path_buf(),
        sync: Duration::from_millis(20),
        base_every: Duration::from_hours(24),
        keep: Duration::from_hours(24),
    }
}

/// A data directory and a backup directory next to each other.
fn places(tag: &str) -> TestResult<(PathBuf, PathBuf, PathBuf)> {
    let root = directory(tag)?;
    let backups = root.join("backups");
    std::fs::create_dir(&backups)?;
    Ok((root.join("data"), backups, root))
}

fn now() -> TestResult<u64> {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
    Ok(u64::try_from(since.as_millis())?)
}

/// The log segments in the data directory `data`.
fn segments(data: &Path) -> TestResult<Vec<u64>> {
    Ok(std::fs::read_dir(data.join("log"))?
        .filter_map(|entry| {
            let name = entry.ok()?.file_name().into_string().ok()?;
            name.strip_suffix(".wfgl")?.parse().ok()
        })
        .collect())
}

/// What `look` finds, asked again until it finds something: for longer than the
/// minute a node waits at most before it tries its backup again.
fn soon<T>(what: &str, mut look: impl FnMut() -> TestResult<Option<T>>) -> TestResult<T> {
    let until = Instant::now() + Duration::from_secs(90);
    loop {
        if let Ok(Some(found)) = look() {
            return Ok(found);
        }
        if Instant::now() > until {
            return Err(format!("never: {what}").into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn backup(backups: &Path) -> TestResult<Backup> {
    Ok(Backups::open(backups)?.only(None)?)
}

/// The first moment after this one that the backup holds: one in the same
/// millisecond may have come before it. A node with nothing new adds none, so
/// this one gets a Flow of another type now and then.
fn reached(node: &QueueNode, backups: &Path) -> TestResult<Moment> {
    let time = now()?;
    let mut tick = 0;
    soon("the backup reaches the moment", || {
        let moment = backup(backups)?.moment(None)?;
        if moment.time > time {
            return Ok(Some(moment));
        }
        if tick % 20 == 0 {
            let options = Term::Map(vec![
                (b"id".to_vec(), Term::text(&format!("tick-{time}-{tick}"))),
                (b"type".to_vec(), Term::text("ticks")),
            ]);
            let command = flow::parse("FLOW.CREATE", &options)?;
            call(|reply| node.execute(command, reply))??;
        }
        tick += 1;
        Ok(None)
    })
}

/// Restores the moment at `at`, or the last, into `target` and opens it.
fn restored(backups: &Path, at: Option<u64>, target: &Path) -> TestResult<QueueNode> {
    let backup = backup(backups)?;
    let moment = backup.moment(at)?;
    backup.restore(&moment, target, busy().log)?;
    open_with(target, busy())
}

fn get(node: &QueueNode, id: &str) -> TestResult<Term> {
    let options = Term::Map(vec![
        (b"id".to_vec(), Term::text(id)),
        (b"full".to_vec(), Term::Bool(true)),
    ]);
    let command = flow::parse("FLOW.GET", &options)?;
    Ok(call(|reply| node.execute(command, reply))??)
}

fn ids(prefix: &str, count: usize) -> Vec<String> {
    (0..count).map(|index| format!("{prefix}{index}")).collect()
}

/// `count` Flows named after `prefix`: a third waiting, a third claimed and a
/// third finished with a result; returns their ids.
fn work(node: &QueueNode, prefix: &str, count: usize) -> TestResult<Vec<String>> {
    let ids = ids(prefix, count);
    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    for chunk in refs.chunks(25) {
        assert!(create(node, chunk)?.iter().all(Result::is_ok));
    }
    let claimed = claim(node, count * 2 / 3)?;
    let done = claimed
        .iter()
        .take(count / 3)
        .map(|job| {
            let mut done = completion(job);
            done.result = Some([b"result-".as_slice(), &job.id].concat());
            done
        })
        .collect();
    assert!(complete(node, done)?.iter().all(Result::is_ok));
    Ok(ids)
}

/// Every Flow of `ids` as `node` reads it.
fn records(node: &QueueNode, ids: &[String]) -> TestResult<Vec<Term>> {
    ids.iter().map(|id| get(node, id)).collect()
}

#[test]
fn every_moment_opens_as_the_node_was_then() -> TestResult {
    let (data, backups, root) = places("backup-moments")?;
    let node = QueueNode::open_backed_up(&data, busy(), to(&backups))?;
    let mut all = Vec::new();
    let mut moments = Vec::new();
    for step in 0..4 {
        all.extend(work(&node, &format!("s{step}-"), 60)?);
        let moment = reached(&node, &backups)?;
        moments.push((moment.time, all.clone(), records(&node, &all)?));
    }
    let first = backup(&backups)?.bases().first().ok_or("no base")?.segment;
    soon("the log of the first moments goes from the node", || {
        node.snapshot()?;
        let oldest = segments(&data)?.into_iter().min().ok_or("no segment")?;
        Ok((oldest > first + 1).then_some(()))
    })?;
    drop(node);

    for (index, (time, ids, before)) in moments.iter().enumerate() {
        let node = restored(&backups, Some(*time), &root.join(format!("r{index}")))?;
        assert_eq!(records(&node, ids)?, *before, "moment {index}");
        let later = format!("s{}-0", index + 1);
        assert_eq!(get(&node, &later)?, Term::Nil, "a later Flow was there");
        // And it goes on from there.
        assert!(create(&node, &[&later])?.iter().all(Result::is_ok));
        assert_ne!(claim(&node, 5)?, []);
    }
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_clean_stop_leaves_the_last_change_in_the_backup() -> TestResult {
    let (data, backups, root) = places("backup-stop")?;
    let slow = BackupConfig {
        sync: Duration::from_millis(300),
        ..to(&backups)
    };
    let ids = {
        let node = QueueNode::open_backed_up(&data, busy(), slow)?;
        reached(&node, &backups)?;
        work(&node, "last-", 30)?
    };
    let node = restored(&backups, None, &root.join("restored"))?;
    for id in &ids {
        assert_ne!(get(&node, id)?, Term::Nil, "{id}");
    }
    drop(node);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_big_value_on_disk_is_in_the_backup() -> TestResult {
    let (data, backups, root) = places("backup-values")?;
    let config = QueueNodeConfig {
        value_disk_after: Duration::ZERO,
        ..busy()
    };
    let payload = vec![b'x'; 200_000];
    let held = |node: &QueueNode| -> TestResult {
        let record = get(node, "big")?;
        let reference = record.get(b"payload_ref").ok_or("no reference")?.clone();
        let options = Term::Map(vec![
            (b"refs".to_vec(), Term::List(vec![reference])),
            (b"max_bytes".to_vec(), Term::Int(1_000_000)),
        ]);
        let command = flow::parse("FLOW.VALUE.MGET", &options)?;
        let values = call(|reply| node.execute(command, reply))??;
        // Not printed: it is 200,000 bytes.
        let whole = values == Term::List(vec![Term::Bin(payload.clone())]);
        assert!(whole, "another value came back");
        Ok(())
    };
    {
        let node = QueueNode::open_backed_up(&data, config, to(&backups))?;
        let options = Term::Map(vec![
            (b"id".to_vec(), Term::text("big")),
            (b"type".to_vec(), Term::text("jobs")),
            (b"payload".to_vec(), Term::Bin(payload.clone())),
        ]);
        let command = flow::parse("FLOW.CREATE", &options)?;
        call(|reply| node.execute(command, reply))??;
        node.snapshot()?;
        work(&node, "after-", 60)?;
        reached(&node, &backups)?;
        held(&node)?;
    }
    let node = restored(&backups, None, &root.join("restored"))?;
    held(&node)?;
    drop(node);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_restore_that_did_not_finish_is_not_opened() -> TestResult {
    let root = directory("backup-restoring")?;
    std::fs::write(root.join(RESTORING), b"")?;
    let refused = QueueNode::open(&root, busy()).err();
    assert_eq!(refused, Some(NodeError::Restoring));
    std::fs::remove_dir_all(root)?;
    Ok(())
}
