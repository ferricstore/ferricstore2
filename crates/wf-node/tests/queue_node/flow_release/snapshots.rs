//! A node without a group says in its snapshot that it stored a release
//! (ADR-048), so an older release refuses the data as a whole: a released
//! Flow that finished is in a cold file, which no start reads.

use std::io::Read;
use std::path::Path;

use wf_application::commands::flow::{self, Term};
use wf_application::commands::queue::{ClaimedFlow, QueueService};
use wf_consensus::group::{OLDEST, RELEASES};
use wf_node::composition::QueueNode;
use wf_storage::snapshot::files::SnapshotFiles;

use super::super::{TestResult, call, directory, log_bytes, open};
use super::{STALE, claim, claim_one, create, events, field, get, held, map, release, run, text};

/// The version byte of a snapshot that names no level, which every release
/// reads, and of one that does.
const PLAIN: u8 = 18;
const LEVELLED: u8 = 19;

/// The version of the newest snapshot under `path`, and the level it names.
fn form(path: &Path) -> TestResult<(u8, u16)> {
    let files = SnapshotFiles::open(&path.join("snapshots"))?;
    let (_, mut body) = files.newest()?.ok_or("no snapshot")?;
    let mut begins = [0; 3];
    body.read_exact(&mut begins)?;
    match begins {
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

#[test]
fn a_rolled_back_release_batch_keeps_snapshots_at_the_plain_version() -> TestResult {
    let path = directory("flow-release-rollback-snapshot")?;
    let node = open(&path, 2)?;
    create(&node, &["a", "b"])?;
    let jobs = claim(&node, "w1", 1_001)?;
    assert_eq!(jobs.len(), 2);
    let [first, second] = jobs.as_slice() else {
        return Err("expected two claimed flows".into());
    };
    let items = Term::List(vec![
        Term::List(vec![
            Term::Bin(first.id.clone()),
            Term::Bin(first.lease_token.clone()),
            Term::Int(i64::try_from(first.fence)?),
        ]),
        Term::List(vec![
            Term::Bin(second.id.clone()),
            Term::Bin(second.lease_token.clone()),
            Term::Int(i64::try_from(second.fence)? + 1),
        ]),
    ]);
    assert_eq!(
        run(
            &node,
            "FLOW.RELEASE_MANY",
            &[
                ("partition_key", text("p")),
                ("items", items),
                ("independent", Term::Bool(false)),
                ("now_ms", Term::Int(1_002)),
            ],
        )?,
        STALE
    );
    for id in ["a", "b"] {
        let record = get(&node, id)?;
        assert_eq!(field(&record, "state"), text("running"), "{id}");
        assert_eq!(field(&record, "releases"), Term::Nil, "{id}");
    }
    node.snapshot()?;
    assert_eq!(form(&path)?, (PLAIN, OLDEST));

    drop(node);
    let node = open(&path, 2)?;
    for id in ["a", "b"] {
        assert_eq!(field(&get(&node, id)?, "state"), text("running"), "{id}");
    }
    node.snapshot()?;
    assert_eq!(form(&path)?, (PLAIN, OLDEST));
    Ok(())
}

/// Claims one Flow of type `t` in `state` using the shard's own clock.
fn claim_state(node: &QueueNode, state: &str) -> TestResult<ClaimedFlow> {
    let req = flow::claim::parse(
        "FLOW.CLAIM_DUE",
        &map(&[
            ("type", text("t")),
            ("state", text(state)),
            ("worker", text("w1")),
            ("lease_ms", Term::Int(600_000)),
            ("limit", Term::Int(1)),
            ("partition_key", text("p")),
        ]),
    )?;
    let mut jobs = call(|reply| QueueService::claim(node, req.request, reply))??;
    jobs.pop()
        .ok_or_else(|| format!("nothing due in {state}").into())
}

fn held_live(job: &ClaimedFlow) -> TestResult<Vec<(&'static str, Term)>> {
    Ok(vec![
        ("id", Term::Bin(job.id.clone())),
        ("partition_key", text("p")),
        ("lease_token", Term::Bin(job.lease_token.clone())),
        ("fencing_token", Term::Int(i64::try_from(job.fence)?)),
    ])
}

fn seed_released_flows(node: &QueueNode, specs: &[(&str, &str)], payload: &[u8]) -> TestResult {
    for (id, state) in specs {
        run(
            node,
            "FLOW.CREATE",
            &[
                ("id", text(id)),
                ("type", text("t")),
                ("state", text(state)),
                ("partition_key", text("p")),
                ("payload", Term::Bin(payload.to_vec())),
            ],
        )??;
        let job = claim_state(node, state)?;
        run(node, "FLOW.RELEASE", &held_live(&job)?)??;
    }
    Ok(())
}

fn verify_mget(node: &QueueNode, reference: &Term, expected: &str) -> TestResult {
    let fetched = run(
        node,
        "FLOW.VALUE.MGET",
        &[("refs", Term::List(vec![reference.clone()]))],
    )??;
    assert_eq!(fetched, Term::List(vec![text(expected)]));
    Ok(())
}

fn apply_direct_mutations_after_release(node: &QueueNode) -> TestResult {
    // Direct complete.
    let job = claim_state(node, "s_comp")?;
    run(node, "FLOW.COMPLETE", &held_live(&job)?)??;

    // Direct retry with error, then direct fail with replacement error.
    let job = claim_state(node, "s_fail")?;
    let mut retry = held_live(&job)?;
    retry.extend([("run_at_ms", Term::Int(1)), ("error", text("err-1"))]);
    run(node, "FLOW.RETRY", &retry)??;
    let job = claim_state(node, "s_fail")?;
    let mut fail = held_live(&job)?;
    fail.push(("error", text("err-2")));
    run(node, "FLOW.FAIL", &fail)??;

    // Direct unleased cancel with reason.
    let canc_fence = field(&get(node, "canc")?, "fencing_token");
    run(
        node,
        "FLOW.CANCEL",
        &[
            ("id", text("canc")),
            ("partition_key", text("p")),
            ("fencing_token", canc_fence),
            ("reason", text("stop")),
        ],
    )??;

    // Direct retry (no error), then direct complete.
    let job = claim_state(node, "s_ret")?;
    let mut retry = held_live(&job)?;
    retry.push(("run_at_ms", Term::Int(1)));
    run(node, "FLOW.RETRY", &retry)??;
    let job = claim_state(node, "s_ret")?;
    run(node, "FLOW.COMPLETE", &held_live(&job)?)??;
    Ok(())
}

fn apply_moving_mutations_after_release(node: &QueueNode) -> TestResult {
    let job = claim_state(node, "s_move")?;
    let mut step = held_live(&job)?;
    step.extend([("from_state", text("s_move")), ("to_state", text("s_next"))]);
    run(node, "FLOW.STEP_CONTINUE", &step)??;
    assert_eq!(field(&get(node, "move")?, "releases"), Term::Nil);

    let moved = get(node, "move")?;
    run(
        node,
        "FLOW.RELEASE",
        &[
            ("id", text("move")),
            ("partition_key", text("p")),
            ("lease_token", field(&moved, "lease_token")),
            ("fencing_token", field(&moved, "fencing_token")),
        ],
    )??;
    assert_eq!(field(&get(node, "move")?, "releases"), Term::Int(1));

    let released_move = get(node, "move")?;
    run(
        node,
        "FLOW.TRANSITION",
        &[
            ("id", text("move")),
            ("partition_key", text("p")),
            ("from_state", text("s_next")),
            ("to_state", text("s_done")),
            ("fencing_token", field(&released_move, "fencing_token")),
        ],
    )??;
    assert_eq!(field(&get(node, "move")?, "releases"), Term::Nil);
    Ok(())
}

#[test]
fn released_flows_keep_direct_delta_paths_and_replay_consistently() -> TestResult {
    let path = directory("flow-release-direct-delta")?;
    let specs = [
        ("comp", "s_comp"),
        ("fail", "s_fail"),
        ("canc", "s_canc"),
        ("ret", "s_ret"),
        ("move", "s_move"),
    ];
    let payload = vec![b'P'; 32 * 1024];
    let node = open(&path, 4)?;
    seed_released_flows(&node, &specs, &payload)?;

    let wal_before = log_bytes(&path)?;
    apply_direct_mutations_after_release(&node)?;
    let delta_bytes = log_bytes(&path)?.saturating_sub(wal_before);
    assert!(
        delta_bytes < 32 * 1024,
        "expected compact delta WAL (< 32 KiB) across 6 non-moving mutations, got {delta_bytes}"
    );
    apply_moving_mutations_after_release(&node)?;

    let capture = |node: &QueueNode| -> TestResult<Vec<(Term, Vec<Term>)>> {
        specs
            .iter()
            .map(|(id, _)| Ok((get(node, id)?, events(node, id)?)))
            .collect()
    };
    let live = capture(&node)?;
    for (idx, (id, _)) in specs.iter().enumerate() {
        let expected = if *id == "move" {
            Term::Nil
        } else {
            Term::Int(1)
        };
        let (record, _) = live.get(idx).ok_or("missing captured flow")?;
        assert_eq!(field(record, "releases"), expected, "{id}");
    }
    let fail_rec = &live.get(1).ok_or("missing fail flow")?.0;
    let err2_ref = field(fail_rec, "error_ref");
    let Term::Bin(err2_bytes) = &err2_ref else {
        return Err("missing error_ref on failed flow".into());
    };
    assert!(
        err2_bytes.ends_with(b":v:e:fail:7"),
        "unexpected error_ref: {err2_ref:?}"
    );
    let err1_ref = Term::Bin(
        String::from_utf8(err2_bytes.clone())?
            .replace(":v:e:fail:7", ":v:e:fail:5")
            .into_bytes(),
    );
    verify_mget(&node, &err2_ref, "err-2")?;
    verify_mget(&node, &err1_ref, "err-1")?;

    // Reopen from WAL replay with a different shard count.
    drop(node);
    let node = open(&path, 2)?;
    assert_eq!(capture(&node)?, live);
    verify_mget(&node, &err2_ref, "err-2")?;
    verify_mget(&node, &err1_ref, "err-1")?;

    // Take snapshot and reopen from snapshot + cold files.
    node.snapshot()?;
    assert_eq!(form(&path)?, (LEVELLED, RELEASES));
    drop(node);
    let node = open(&path, 2)?;
    assert_eq!(capture(&node)?, live);
    verify_mget(&node, &err2_ref, "err-2")?;
    verify_mget(&node, &err1_ref, "err-1")?;
    Ok(())
}
