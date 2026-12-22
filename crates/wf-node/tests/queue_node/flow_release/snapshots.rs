//! A node without a group says in its snapshot that it stored a release
//! (ADR-048), so an older release refuses the data as a whole: a released
//! Flow that finished is in a cold file, which no start reads.

use std::path::Path;

use wf_consensus::group::{OLDEST, RELEASES};
use wf_node::composition::QueueNode;
use wf_storage::snapshot::files::SnapshotFiles;

use super::super::{TestResult, directory, open};
use super::{claim_one, create, events, field, get, held, release, run, text};

/// The version byte of a snapshot that names no level, which every release
/// reads, and of one that does.
const PLAIN: u8 = 18;
const LEVELLED: u8 = 19;

/// The version of the newest snapshot under `path`, and the level it names.
fn form(path: &Path) -> TestResult<(u8, u16)> {
    let files = SnapshotFiles::open(&path.join("snapshots"))?;
    let (_, body) = files.newest()?.ok_or("no snapshot")?;
    match *body.first_chunk::<3>().ok_or("no version")? {
        [LEVELLED, high, low] => Ok((LEVELLED, u16::from_be_bytes([high, low]))),
        [version, ..] => Ok((version, OLDEST)),
    }
}

/// Runs Flow `id` to its end, released on the way when `released`.
fn finish(node: &QueueNode, id: &str, now: i64, released: bool) -> TestResult {
    create(node, &[id])?;
    if released {
        let job = claim_one(node, "w1", now)?;
        assert_eq!(release(node, &job, now, &[])?, Ok(text("OK")));
    }
    let job = claim_one(node, "w1", now)?;
    run(node, "FLOW.COMPLETE", &held(&job, now)?)??;
    Ok(())
}

#[test]
fn a_node_that_stored_no_release_writes_the_snapshots_it_always_did() -> TestResult {
    let path = directory("flow-release-plain-snapshot")?;
    let node = open(&path, 2)?;
    finish(&node, "a", 1_001, false)?;
    node.snapshot()?;
    assert_eq!(form(&path)?, (PLAIN, OLDEST));
    drop(node);
    let node = open(&path, 2)?;
    assert_eq!(field(&get(&node, "a")?, "state"), text("completed"));
    node.snapshot()?;
    assert_eq!(form(&path)?, (PLAIN, OLDEST));
    Ok(())
}

#[test]
fn a_node_that_stored_a_release_says_so_in_every_snapshot_after() -> TestResult {
    // With the release in the log when the node starts again, and without.
    for replayed in [false, true] {
        let path = directory("flow-release-levelled-snapshot")?;
        let mut node = open(&path, 2)?;
        finish(&node, "a", 1_001, true)?;
        let (record, history) = (get(&node, "a")?, events(&node, "a")?);
        if replayed {
            drop(node);
            node = open(&path, 2)?;
        }
        node.snapshot()?;
        assert_eq!(form(&path)?, (LEVELLED, RELEASES), "{replayed}");

        // The next start finds the finished Flow on disk only, and the
        // snapshot after it has nothing else to say.
        drop(node);
        let node = open(&path, 2)?;
        node.snapshot()?;
        assert_eq!(form(&path)?, (LEVELLED, RELEASES), "{replayed}");
        assert_eq!(get(&node, "a")?, record, "{replayed}");
        assert_eq!(events(&node, "a")?, history, "{replayed}");
    }
    Ok(())
}
