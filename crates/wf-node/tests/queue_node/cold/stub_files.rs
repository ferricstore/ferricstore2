//! Stub files (ADR-021): a snapshot writes each finished Flow's stub once,
//! to the stub file of its removal hour, and lists the stubs written before
//! that left for as long as their file can be named; a restart reads them
//! back, with any shard count.

use std::path::Path;
use std::time::Duration;

use wf_application::commands::flow::Term;
use wf_node::composition::{QueueNode, QueueNodeConfig};

use super::super::{TestResult, claim, complete, completion, directory, open, open_with};
use super::{assert_finished, field, finish, get, history, rewind_to_created};

fn bytes_in(path: &Path, suffix: &str) -> TestResult<u64> {
    let Ok(entries) = std::fs::read_dir(path) else {
        return Ok(0);
    };
    let mut total = 0;
    for entry in entries {
        let entry = entry?;
        if entry.file_name().to_string_lossy().ends_with(suffix) {
            total += entry.metadata()?.len();
        }
    }
    Ok(total)
}

fn snapshot_bytes(path: &Path) -> TestResult<u64> {
    bytes_in(&path.join("snapshots"), ".snapshot")
}

fn stub_bytes(path: &Path) -> TestResult<u64> {
    bytes_in(&path.join("stubs"), ".stubs")
}

/// Longer than the cold writer's coalescing window (120 ms, ADR-016) and
/// its sync, with room for a loaded machine.
const COLD_WAIT: Duration = Duration::from_millis(400);

/// Waits for the cold writer, then reads every Flow, so each shard runs a
/// round that turns the durable ones into stubs; twice, for a batch the
/// first reads sent on.
fn settle(node: &QueueNode, ids: &[String]) -> TestResult {
    for _ in 0..2 {
        std::thread::sleep(COLD_WAIT);
        for id in ids {
            get(node, id)?;
        }
    }
    Ok(())
}

#[test]
fn a_snapshot_writes_only_the_stubs_new_since_the_last() -> TestResult {
    let path = directory("stubs-once")?;
    let node = open(&path, 2)?;
    let ids = finish(&node, "o", 400)?;
    settle(&node, &ids)?;
    node.snapshot()?;
    let stubs_before = stub_bytes(&path)?;
    let later = finish(&node, "p", 4)?;
    settle(&node, &later)?;
    node.snapshot()?;
    let body = snapshot_bytes(&path)?;
    assert!(
        body < 400 * 50,
        "the second snapshot holds the 400 earlier stubs again: {body} bytes"
    );
    let added = stub_bytes(&path)? - stubs_before;
    assert!(
        added < 4 * 1_024,
        "the second snapshot wrote more than its 4 new stubs: {added} bytes"
    );
    Ok(())
}

#[test]
fn stubs_written_by_earlier_snapshots_come_back_with_any_shard_count() -> TestResult {
    let path = directory("stubs-restart")?;
    let all = {
        let node = open(&path, 3)?;
        let first = finish(&node, "a", 60)?;
        settle(&node, &first)?;
        node.snapshot()?;
        let second = finish(&node, "b", 60)?;
        settle(&node, &second)?;
        node.snapshot()?;
        // Replayed from the log after the last snapshot.
        let third = finish(&node, "c", 20)?;
        [first, second, third].concat()
    };
    {
        let node = open(&path, 2)?;
        assert_finished(&node, &all)?;
        node.snapshot()?;
    }
    let node = open(&path, 5)?;
    assert_finished(&node, &all)?;
    Ok(())
}

#[test]
fn a_stub_that_left_stays_gone_after_a_restart() -> TestResult {
    let path = directory("stubs-gone")?;
    let (rewound, kept, changed) = {
        let node = open(&path, 2)?;
        let ids = finish(&node, "g", 2)?;
        settle(&node, &ids)?;
        node.snapshot()?;
        let [rewound, kept] = <[String; 2]>::try_from(ids).map_err(|_| "two Flows")?;
        rewind_to_created(&node, &rewound)?;
        node.snapshot()?;
        let changed = history(&node, &rewound)?;
        (rewound, kept, changed)
    };
    {
        let node = open(&path, 3)?;
        assert_eq!(field(&get(&node, &rewound)?, "state"), Term::text("queued"));
        assert_eq!(history(&node, &rewound)?, changed);
        assert_finished(&node, std::slice::from_ref(&kept))?;
        let again = claim(&node, 1)?;
        assert_eq!(again.len(), 1, "the rewound Flow is claimed again");
        assert!(
            complete(&node, again.iter().map(completion).collect())?
                .iter()
                .all(Result::is_ok)
        );
        settle(&node, std::slice::from_ref(&rewound))?;
        node.snapshot()?;
    }
    let node = open(&path, 2)?;
    assert_eq!(
        field(&get(&node, &rewound)?, "state"),
        Term::text("completed")
    );
    let Term::List(events) = history(&node, &rewound)? else {
        return Err("history is not a list".into());
    };
    assert!(
        events.len() > 3,
        "the latest stub, not the first: {events:?}"
    );
    assert_finished(&node, &[kept])?;
    Ok(())
}

/// A node whose finished Flows are kept for `retention_ms`.
fn kept_for(path: &Path, retention_ms: u64) -> TestResult<QueueNode> {
    open_with(
        path,
        QueueNodeConfig {
            shards: 2,
            retention_ms,
            ..QueueNodeConfig::default()
        },
    )
}

/// A Flow finished first, one a moment later, and the first rewound and
/// claimed again: it left its stub file before its removal, and the earliest
/// removal left is the second Flow's, past the first's. Returns the first and
/// its state, which is not a finished one.
fn rewound_before_the_next_removal(node: &QueueNode) -> TestResult<(String, Term)> {
    let first = finish(node, "l", 1)?;
    std::thread::sleep(Duration::from_millis(50));
    let second = finish(node, "m", 1)?;
    settle(node, &[first.clone(), second].concat())?;
    node.snapshot()?;
    let [rewound] = <[String; 1]>::try_from(first).map_err(|_| "one Flow")?;
    rewind_to_created(node, &rewound)?;
    assert_eq!(claim(node, 1)?.len(), 1, "the rewound Flow runs again");
    node.snapshot()?;
    let state = field(&get(node, &rewound)?, "state");
    assert_ne!(state, Term::text("completed"), "the Flow is not finished");
    assert_ne!(state, Term::Nil, "the Flow exists");
    Ok((rewound, state))
}

/// A snapshot names every stub file from the hour of the earliest removal
/// scheduled, so a Flow finishing under a shorter retention (the node opened
/// with another) names again the files of a Flow rewound before, which must
/// stay gone: its old stub would take the place of the Flow that runs now.
#[test]
fn a_rewound_flow_stays_rewound_when_a_shorter_retention_lowers_the_earliest_removal() -> TestResult
{
    let path = directory("stubs-lower-low")?;
    let (rewound, state) = rewound_before_the_next_removal(&open(&path, 2)?)?;
    {
        let node = kept_for(&path, 60_000)?;
        let later = finish(&node, "n", 1)?;
        settle(&node, &later)?;
        node.snapshot()?;
    }
    let node = open(&path, 2)?;
    assert_eq!(
        field(&get(&node, &rewound)?, "state"),
        state,
        "the old stub took the place of the rewound Flow"
    );
    Ok(())
}

/// The same, through a restart between: the restored node lists the stub as
/// gone again, whatever reason it was skipped for.
#[test]
fn a_rewound_flow_stays_rewound_through_a_restart_and_a_shorter_retention() -> TestResult {
    let path = directory("stubs-lower-low-twice")?;
    let (rewound, state) = rewound_before_the_next_removal(&open(&path, 2)?)?;
    {
        let node = open(&path, 3)?;
        node.snapshot()?;
    }
    {
        let node = kept_for(&path, 60_000)?;
        let later = finish(&node, "n", 1)?;
        settle(&node, &later)?;
        node.snapshot()?;
    }
    let node = open(&path, 2)?;
    assert_eq!(
        field(&get(&node, &rewound)?, "state"),
        state,
        "the old stub took the place of the rewound Flow"
    );
    Ok(())
}

#[test]
fn stub_files_go_once_retention_removed_their_stubs() -> TestResult {
    let path = directory("stubs-retention")?;
    let config = QueueNodeConfig {
        shards: 2,
        retention_ms: 1_500,
        ..QueueNodeConfig::default()
    };
    {
        let node = open_with(&path, config)?;
        let ids = finish(&node, "r", 10)?;
        settle(&node, &ids)?;
        node.snapshot()?;
        std::thread::sleep(Duration::from_millis(2_500));
        for id in &ids {
            assert_eq!(get(&node, id)?, Term::Nil, "{id} removed");
        }
        node.snapshot()?;
        assert_eq!(stub_bytes(&path)?, 0, "no stub file is needed");
    }
    let node = open_with(&path, config)?;
    assert_eq!(get(&node, "r0")?, Term::Nil);
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_failed_snapshot_leaves_its_stubs_to_the_next() -> TestResult {
    use std::os::unix::fs::PermissionsExt;

    let path = directory("stubs-failed")?;
    let all = {
        let node = open(&path, 2)?;
        let first = finish(&node, "f", 10)?;
        settle(&node, &first)?;
        node.snapshot()?;
        let stubs = path.join("stubs");
        let locked = std::fs::Permissions::from_mode(0o500);
        std::fs::set_permissions(&stubs, locked.clone())?;
        for entry in std::fs::read_dir(&stubs)? {
            std::fs::set_permissions(entry?.path(), std::fs::Permissions::from_mode(0o400))?;
        }
        let second = finish(&node, "h", 10)?;
        settle(&node, &second)?;
        let refused = node.snapshot();
        for entry in std::fs::read_dir(&stubs)? {
            std::fs::set_permissions(entry?.path(), std::fs::Permissions::from_mode(0o600))?;
        }
        std::fs::set_permissions(&stubs, std::fs::Permissions::from_mode(0o700))?;
        assert!(refused.is_err(), "the stub files could not be written");
        node.snapshot()?;
        [first, second].concat()
    };
    let node = open(&path, 2)?;
    assert_finished(&node, &all)?;
    Ok(())
}
