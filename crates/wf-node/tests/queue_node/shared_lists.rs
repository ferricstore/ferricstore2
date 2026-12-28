//! The files hold a long history about as memory does (ADR-058): each event
//! says what its Flow carried, and a list that did not change is written
//! once, in a snapshot and in the file of a finished Flow. The format level
//! of a node that wrote such a history says so to an older release.

use std::io::Read;
use std::path::Path;
use std::time::{Duration, Instant};

use wf_application::commands::flow::{self, FlowService, Term};
use wf_consensus::group::{LISTS, OLDEST};
use wf_node::composition::{QueueNode, QueueNodeConfig};
use wf_storage::snapshot::files::SnapshotFiles;

use super::{TestResult, call, directory, open_with};

/// The version byte of a snapshot that names no level, and of one that does.
const PLAIN: u8 = 18;
const LEVELLED: u8 = 19;

fn text(value: &str) -> Term {
    Term::text(value)
}

fn run(node: &QueueNode, name: &str, entries: &[(&str, Term)]) -> TestResult<Term> {
    let entries = entries
        .iter()
        .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()));
    let command = flow::parse(name, &Term::Map(entries.collect()))?;
    Ok(call(|reply| node.execute(command, reply))??)
}

/// One shard that takes a snapshot only when asked.
fn open(path: &Path) -> TestResult<QueueNode> {
    let config = QueueNodeConfig {
        shards: 1,
        snapshot_segments: 0,
        ..QueueNodeConfig::default()
    };
    open_with(path, config)
}

fn create(node: &QueueNode, id: &str) -> TestResult {
    run(
        node,
        "FLOW.CREATE",
        &[
            ("id", text(id)),
            ("type", text("order")),
            ("state", text("new")),
            ("partition_key", text("p")),
            ("run_at_ms", Term::Int(1_000)),
            ("now_ms", Term::Int(1_000)),
        ],
    )?;
    Ok(())
}

/// Puts `values` named values on Flow `id` one by one, then signals it
/// `signals` times: an event each.
fn live(node: &QueueNode, id: &str, values: i64, signals: i64) -> TestResult {
    for index in 0..values {
        run(
            node,
            "FLOW.VALUE.PUT",
            &[
                ("owner_flow_id", text(id)),
                ("partition_key", text("p")),
                ("name", text(&format!("value-{index:03}"))),
                ("value", text("v")),
                ("now_ms", Term::Int(1_001 + index)),
            ],
        )?;
    }
    for index in 0..signals {
        run(
            node,
            "FLOW.SIGNAL",
            &[
                ("id", text(id)),
                ("signal", text("tick")),
                ("partition_key", text("p")),
                ("now_ms", Term::Int(2_001 + index)),
            ],
        )?;
    }
    Ok(())
}

/// Claims Flow `id`, the only one due, and completes it.
fn finish(node: &QueueNode, id: &str) -> TestResult {
    let claim = flow::claim::parse(
        "FLOW.CLAIM_DUE",
        &Term::Map(vec![
            (b"type".to_vec(), text("order")),
            (b"state".to_vec(), text("new")),
            (b"worker".to_vec(), text("w")),
            (b"partition_key".to_vec(), text("p")),
            (b"now_ms".to_vec(), Term::Int(9_000)),
        ]),
    )?;
    let jobs = call(|reply| {
        wf_application::commands::queue::QueueService::claim(node, claim.request, reply);
    })??;
    let [job] = jobs.as_slice() else {
        return Err(format!("{} jobs, not one", jobs.len()).into());
    };
    run(
        node,
        "FLOW.COMPLETE",
        &[
            ("id", text(id)),
            ("partition_key", text("p")),
            ("lease_token", Term::Bin(job.lease_token.clone())),
            ("fencing_token", Term::Int(i64::try_from(job.fence)?)),
            ("now_ms", Term::Int(9_001)),
        ],
    )?;
    Ok(())
}

/// Flow `id` and its whole history.
fn read(node: &QueueNode, id: &str) -> TestResult<(Term, Term)> {
    let key = [("id", text(id)), ("partition_key", text("p"))];
    let history = [key.clone().as_slice(), &[("count", Term::Int(1_000))]].concat();
    Ok((
        run(node, "FLOW.GET", &key)?,
        run(node, "FLOW.HISTORY", &history)?,
    ))
}

/// The newest snapshot's length, version and level.
fn snapshot(path: &Path) -> TestResult<(u64, u8, u16)> {
    let files = SnapshotFiles::open(&path.join("snapshots"))?;
    let (_, mut body) = files.newest()?.ok_or("no snapshot")?;
    let mut begins = [0; 3];
    body.read_exact(&mut begins)?;
    let rest = std::io::copy(&mut body, &mut std::io::sink())?;
    Ok(match begins {
        [LEVELLED, high, low] => (rest, LEVELLED, u16::from_be_bytes([high, low])),
        [version, ..] => (rest, version, OLDEST),
    })
}

/// The bytes of the cold files under `path`, once they stopped growing.
fn cold_bytes(path: &Path) -> TestResult<u64> {
    let read = || -> TestResult<u64> {
        let mut total = 0;
        for entry in std::fs::read_dir(path.join("cold"))? {
            total += entry?.metadata()?.len();
        }
        Ok(total)
    };
    let (mut last, until) = (0, Instant::now() + Duration::from_secs(20));
    while Instant::now() < until {
        let now = read()?;
        if now > 0 && now == last {
            return Ok(now);
        }
        last = now;
        std::thread::sleep(Duration::from_millis(100));
    }
    Err("no cold file".into())
}

#[test]
fn a_snapshot_holds_the_lists_of_a_long_history_once() -> TestResult {
    let path = directory("shared-lists-snapshot")?;
    let node = open(&path)?;
    create(&node, "a")?;
    live(&node, "a", 60, 200)?;
    let before = read(&node, "a")?;
    node.snapshot()?;
    // The last list is about 6 KB, and 230 events carry one near it.
    let (length, version, level) = snapshot(&path)?;
    assert!(length < 100_000, "a snapshot of {length} bytes");
    assert_eq!((version, level), (LEVELLED, LISTS));
    drop(node);

    // Read back, it is the same, and goes on.
    let node = open(&path)?;
    assert_eq!(read(&node, "a")?, before);
    live(&node, "a", 0, 1)?;
    let after = read(&node, "a")?;
    node.snapshot()?;
    drop(node);
    let node = open(&path)?;
    assert_eq!(read(&node, "a")?, after);
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[test]
fn a_finished_flow_s_file_holds_the_lists_once() -> TestResult {
    let path = directory("shared-lists-cold")?;
    let node = open(&path)?;
    create(&node, "a")?;
    live(&node, "a", 60, 200)?;
    finish(&node, "a")?;
    let before = read(&node, "a")?;
    let length = cold_bytes(&path)?;
    assert!(length < 100_000, "a cold file of {length} bytes");
    // The snapshot names the file only, and says what is in it.
    node.snapshot()?;
    let (_, version, level) = snapshot(&path)?;
    assert_eq!((version, level), (LEVELLED, LISTS));
    drop(node);
    let node = open(&path)?;
    assert_eq!(read(&node, "a")?, before);
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[test]
fn a_short_history_is_written_as_every_release_reads_it() -> TestResult {
    let path = directory("shared-lists-short")?;
    let node = open(&path)?;
    create(&node, "a")?;
    live(&node, "a", 1, 2)?;
    let before = read(&node, "a")?;
    node.snapshot()?;
    let (_, version, level) = snapshot(&path)?;
    assert_eq!((version, level), (PLAIN, OLDEST));
    finish(&node, "a")?;
    let _written = cold_bytes(&path)?;
    node.snapshot()?;
    let (_, version, level) = snapshot(&path)?;
    assert_eq!((version, level), (PLAIN, OLDEST));
    drop(node);
    let node = open(&path)?;
    assert_ne!(read(&node, "a")?, before);
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}
