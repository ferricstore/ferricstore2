//! A node's backup (ADR-049): any moment since its first base opens again as
//! a node of its own, whatever the node deleted since; a backup that cannot
//! be written costs the node nothing but the backup.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
use wf_application::commands::flow::{self, FlowService, Term};
use wf_node::composition::{BackupConfig, NodeError, QueueNode, QueueNodeConfig};
use wf_node::settings::Verb;
use wf_node::verbs;
use wf_storage::backup::{Backup, BackupDirectory, Backups, Moment, RESTORING};
use wf_storage::log::GroupLogLimits;

use super::{TestResult, call, claim, complete, completion, create, directory, open_with};

mod faults;
mod kept;
mod killed;

/// Small segments and a snapshot every second one, so the node deletes its
/// log, stub files and cold files all the time.
pub(super) fn busy() -> QueueNodeConfig {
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

pub(super) fn to(directory: &Path) -> BackupConfig {
    BackupConfig {
        directory: directory.to_path_buf(),
        sync: Duration::from_millis(20),
        base_every: Duration::from_hours(24),
        keep: Duration::from_hours(24),
    }
}

/// A data directory and a backup directory next to each other.
pub(super) fn places(tag: &str) -> TestResult<(PathBuf, PathBuf, PathBuf)> {
    let root = directory(tag)?;
    let backups = root.join("backups");
    std::fs::create_dir(&backups)?;
    Ok((root.join("data"), backups, root))
}

pub(super) fn now() -> TestResult<u64> {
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
pub(super) fn soon<T>(
    what: &str,
    mut look: impl FnMut() -> TestResult<Option<T>>,
) -> TestResult<T> {
    let until = Instant::now() + Duration::from_secs(90);
    loop {
        let last = match look() {
            Ok(Some(found)) => return Ok(found),
            Ok(None) => "nothing yet".to_owned(),
            Err(error) => error.to_string(),
        };
        if Instant::now() > until {
            return Err(format!("never: {what}; last: {last}").into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn backup(backups: &Path) -> TestResult<Backup> {
    Ok(Backups::open(backups)?.only(None)?)
}

/// Gives `node` a Flow of a type and a name of its own, so that there is
/// something to back up.
pub(super) fn tick(node: &QueueNode) -> TestResult {
    static TICKS: AtomicU64 = AtomicU64::new(0);
    let id = format!("tick-{}", TICKS.fetch_add(1, Ordering::Relaxed));
    let options = Term::Map(vec![
        (b"id".to_vec(), Term::text(&id)),
        (b"type".to_vec(), Term::text("ticks")),
    ]);
    let command = flow::parse("FLOW.CREATE", &options)?;
    call(|reply| node.execute(command, reply))??;
    Ok(())
}

/// The first moment after this one that the backup holds: one in the same
/// millisecond may have come before it. A node with nothing new adds none, so
/// this one gets a Flow of another type now and then.
fn reached(node: &QueueNode, backups: &Path) -> TestResult<Moment> {
    let time = now()?;
    let mut at = 0;
    soon("the backup reaches the moment", || {
        let moment = backup(backups)?.moment(None)?;
        if moment.time > time {
            return Ok(Some(moment));
        }
        if at % 20 == 0 {
            tick(node)?;
        }
        at += 1;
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

pub(super) fn get(node: &QueueNode, id: &str) -> TestResult<Term> {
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
pub(super) fn work(node: &QueueNode, prefix: &str, count: usize) -> TestResult<Vec<String>> {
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
pub(super) fn records(node: &QueueNode, ids: &[String]) -> TestResult<Vec<Term>> {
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

/// First `.cold` file found inside `data/cold/`.
fn first_cold_file(data: &Path) -> TestResult<PathBuf> {
    for entry in std::fs::read_dir(data.join("cold"))? {
        let path = entry?.path();
        if path.extension().and_then(|ext| ext.to_str()) == Some("cold") {
            return Ok(path);
        }
    }
    Err("no cold file found".into())
}

#[test]
fn verify_cold_checks_stubs_and_detects_corrupted_or_missing_cold_files() -> TestResult {
    let root = directory("backup-verify-cold")?;
    let data = root.join("data");
    {
        let node = open_with(&data, busy())?;
        work(&node, "cold-", 30)?;
    }
    // Reopen replays the 10 finished Flows and `cold::tidy` settles them into
    // cold stubs before returning; snapshotting locks those stubs in place.
    {
        let node = open_with(&data, busy())?;
        assert_eq!(node.verify_cold()?, 10);
        node.snapshot()?;
    }

    let cold_file = first_cold_file(&data)?;
    let original = std::fs::read(&cold_file)?;

    // Corrupted cold file fails verify_cold (CRC32 mismatch).
    let mut corrupt = original;
    if let Some(last) = corrupt.last_mut() {
        *last ^= 0xff;
    }
    std::fs::write(&cold_file, &corrupt)?;
    let node = open_with(&data, busy())?;
    assert_eq!(node.verify_cold(), Err(NodeError::Cold));
    drop(node);

    // Missing cold file fails verify_cold.
    std::fs::remove_file(&cold_file)?;
    let node = open_with(&data, busy())?;
    assert_eq!(node.verify_cold(), Err(NodeError::Cold));
    drop(node);

    std::fs::remove_dir_all(root)?;
    Ok(())
}

fn hex_digest(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut out = String::with_capacity(64);
    for byte in Sha256::digest(bytes) {
        let _written = write!(out, "{byte:02x}");
    }
    out
}

fn first_base_manifest(backups: &Path) -> TestResult<(PathBuf, PathBuf)> {
    let id = Backups::open(backups)?
        .ids()
        .first()
        .cloned()
        .ok_or("no backup id")?;
    let dir = backups.join(&id);
    let base_path = std::fs::read_dir(dir.join("bases"))?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| path.extension().and_then(|ext| ext.to_str()) == Some("base"))
        .ok_or("no base file")?;
    Ok((dir, base_path))
}

fn patch_snapshot_line(dir: &Path, line: &str) -> TestResult<Option<String>> {
    let Some(rest) = line.strip_prefix("file ") else {
        return Ok(None);
    };
    if !rest.ends_with(".snapshot") {
        return Ok(None);
    }
    let mut parts = rest.splitn(4, ' ');
    let old_digest = parts.next().ok_or("missing digest")?;
    let length = parts.next().ok_or("missing length")?;
    let modified = parts.next().ok_or("missing modified")?;
    let rel_path = parts.next().ok_or("missing path")?;
    let mut bytes = std::fs::read(dir.join("files").join(old_digest))?;
    // File header is 24 bytes ("WFSNAP01" + id + body_len), followed by
    // version byte (19) and 2-byte big-endian format level.
    assert_eq!(bytes.get(24), Some(&19), "expected version-19 snapshot");
    if let Some(level_slot) = bytes.get_mut(25..27) {
        level_slot.copy_from_slice(&[0xff, 0xff]);
    }
    let new_digest = hex_digest(&bytes);
    std::fs::write(dir.join("files").join(&new_digest), &bytes)?;
    Ok(Some(format!(
        "file {new_digest} {length} {modified} {rel_path}"
    )))
}

/// Rewrites the first base manifest in `backups` by patching its version-19
/// snapshot file to carry an unreadable future format level, so
/// `verbs::restore` refuses it before writing anything.
fn bump_backup_snapshot_level(backups: &Path) -> TestResult {
    use std::fmt::Write as _;

    let (dir, base_path) = first_base_manifest(backups)?;
    let text = std::fs::read_to_string(&base_path)?;
    let (body, _) = text
        .strip_suffix('\n')
        .and_then(|rest| rest.rsplit_once("\nsum "))
        .ok_or("malformed base manifest")?;
    let mut rebuilt = String::new();
    let mut patched = false;
    for line in body.lines() {
        if let Some(updated) = patch_snapshot_line(&dir, line)? {
            let _written = writeln!(rebuilt, "{updated}");
            patched = true;
        } else {
            let _written = writeln!(rebuilt, "{line}");
        }
    }
    assert!(patched, "base manifest had no snapshot file");
    let sum = hex_digest(rebuilt.as_bytes());
    let _written = writeln!(rebuilt, "sum {sum}");
    std::fs::write(&base_path, rebuilt)?;
    Ok(())
}

/// Creates, claims and releases `"rel-1"` so `node` raises its snapshot
/// format level above `OLDEST` (version 19 / `LEVELLED` snapshot).
pub(super) fn create_released_flow(node: &QueueNode) -> TestResult {
    assert!(create(node, &["rel-1"])?.iter().all(Result::is_ok));
    // Another Flow may be due too.
    let jobs = claim(node, 10)?;
    let job = jobs.iter().find(|job| job.id == b"rel-1");
    let job = job.ok_or("not claimed")?;
    let options = Term::Map(vec![
        (b"id".to_vec(), Term::Bin(job.id.clone())),
        (b"lease_token".to_vec(), Term::Bin(job.lease_token.clone())),
        (b"fencing_token".to_vec(), Term::int(job.fence)),
    ]);
    let release = flow::parse("FLOW.RELEASE", &options)?;
    call(|reply| node.execute(release, reply))??;
    let released = get(node, "rel-1")?;
    assert_eq!(released.get(b"releases"), Some(&Term::Int(1)));
    Ok(())
}

#[test]
fn a_backup_of_released_flows_restores_verifies_and_rejects_future_format_level() -> TestResult {
    let (data, backups, root) = places("backup-released")?;
    create_released_flow(&open_with(&data, busy())?)?;
    {
        let node = QueueNode::open_backed_up(&data, busy(), to(&backups))?;
        reached(&node, &backups)?;
    }

    let scratch = root.join("scratch");
    let verified = verbs::perform(&Verb::Verify {
        from: backups.clone(),
        scratch: scratch.clone(),
        at: None,
        node: None,
    })?;
    assert!(verified.contains("1 Flow waiting"), "{verified}");
    assert!(!scratch.exists());

    let restored_dir = root.join("restored");
    verbs::perform(&Verb::Restore {
        from: backups.clone(),
        data_dir: restored_dir.clone(),
        at: None,
        node: None,
    })?;
    let node = open_with(&restored_dir, busy())?;
    let record = get(&node, "rel-1")?;
    assert_eq!(record.get(b"state"), Some(&Term::text("queued")));
    assert_eq!(record.get(b"releases"), Some(&Term::Int(1)));
    drop(node);

    bump_backup_snapshot_level(&backups)?;
    let future_target = root.join("future");
    let Err(message) = verbs::perform(&Verb::Restore {
        from: backups.clone(),
        data_dir: future_target.clone(),
        at: None,
        node: None,
    }) else {
        return Err("expected restore to refuse a newer format level".into());
    };
    assert!(message.contains("newer format"), "{message}");
    assert!(!future_target.exists());

    let future_scratch = root.join("future-verify");
    let Err(verify_msg) = verbs::perform(&Verb::Verify {
        from: backups,
        scratch: future_scratch.clone(),
        at: None,
        node: None,
    }) else {
        return Err("expected verify to refuse a newer format level".into());
    };
    assert!(verify_msg.contains("newer format"), "{verify_msg}");
    assert!(!future_scratch.exists());

    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn divergent_shorter_previous_segment_at_zero_length_tail_forks_new_backup_id() -> TestResult {
    let (data, backups, root) = places("backup-diverge-zero-tail")?;
    let cfg = QueueNodeConfig {
        snapshot_segments: 0,
        ..busy()
    };
    let first_id = {
        let node = QueueNode::open_backed_up(&data, cfg, to(&backups))?;
        let id = reached(&node, &backups)?.base.id;
        let mut step = 0_u32;
        while segments(&data)?.len() < 2 {
            work(&node, &format!("d{step}-"), 30)?;
            step = step.saturating_add(1);
            assert!(step < 20, "log never rolled a second segment");
        }
        id
    };

    let mut segs = segments(&data)?;
    segs.sort_unstable();
    let seg = *segs.last().ok_or("missing latest segment")?;
    let prev = seg.checked_sub(1).ok_or("missing previous segment")?;
    let prev_bytes = std::fs::read(data.join("log").join(format!("{prev:020}.wfgl")))?;
    let shorter = prev_bytes.len() / 2;
    assert!(shorter > 0, "previous segment unexpectedly short");

    // Replace the backup log with a shorter closed `prev` and a zero-length
    // open `seg`, simulating a divergent backup whose tail is `(seg, 0)`.
    let backup_log_dir = backups.join(&first_id).join("log");
    for entry in std::fs::read_dir(&backup_log_dir)? {
        std::fs::remove_file(entry?.path())?;
    }
    {
        let dir = BackupDirectory::open(&backups, &first_id)?;
        let mut blog = dir.log();
        let prefix = prev_bytes.get(..shorter).ok_or("prefix slice")?;
        let shorter_u64 = u64::try_from(shorter)?;
        let ts = now()?;
        blog.append(prev, 0, prefix)?;
        blog.synced(prev, shorter_u64, ts, true)?;
        blog.synced(seg, 0, ts.saturating_add(1), false)?;
    }

    let node = QueueNode::open_backed_up(&data, cfg, to(&backups))?;
    let ids = soon("divergent shorter prev forks a new backup id", || {
        let ids = Backups::open(&backups)?.ids().to_vec();
        Ok((ids.len() == 2).then_some(ids))
    })?;
    let new_id = ids
        .iter()
        .find(|id| **id != first_id)
        .ok_or("missing forked backup id")?;
    soon("forked backup completes a base", || {
        Ok(Backups::open(&backups)?
            .only(Some(new_id))?
            .moment(None)
            .ok())
    })?;
    drop(node);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn startup_clears_leftover_backup_links_and_refuses_backup_dir_inside_data_dir() -> TestResult {
    let (data, _backups, root) = places("backup-links-clear")?;
    let links_dir = data.join("backup");
    std::fs::create_dir_all(&links_dir)?;
    std::fs::write(links_dir.join("0"), b"stale-hard-link")?;

    let node = open_with(&data, busy())?;
    assert!(!links_dir.exists(), "startup left stale backup/ links");
    drop(node);

    assert!(QueueNode::open_backed_up(&data, busy(), to(&data.join("inside"))).is_err());
    assert!(QueueNode::open_backed_up(&data, busy(), to(&data.join("../data/inside"))).is_err());

    std::fs::remove_dir_all(root)?;
    Ok(())
}
