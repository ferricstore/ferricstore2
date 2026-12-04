//! Values above 64 KiB in a replicated group (ADR-029): every member moves
//! its own to disk as it applies the change that set them, a new leader
//! reads them, and a member that installs a snapshot gets their bytes in
//! it and moves them to its own disk.

use std::collections::BTreeMap;
use std::path::Path;

use wf_application::commands::flow::{self, FlowService, Term};
use wf_node::composition::QueueNode;

use super::kept_on_disk::wait_for_cold;
use super::replica::{MEMBERS, batch, open_with, peers, serving, snapshotted};
use super::{TestResult, call, directory};

/// Above the largest value a read returns inline (64 KiB).
const BIG: usize = 100_000;

fn run(node: &QueueNode, name: &str, entries: &[(&str, Term)]) -> TestResult<Term> {
    let args = Term::Map(
        entries
            .iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
            .collect(),
    );
    let command = flow::parse(name, &args)?;
    Ok(call(|reply| node.execute(command, reply))??)
}

fn payload(index: usize) -> Vec<u8> {
    let mut bytes = format!("replicated-{index}:")
        .into_bytes()
        .repeat(BIG / 13 + 1);
    bytes.truncate(BIG);
    bytes
}

/// Creates Flows `big-0..count` with big payloads through `node`; their
/// payload references.
fn create_big(node: &QueueNode, count: usize) -> TestResult<Vec<Term>> {
    let mut refs = Vec::new();
    for index in 0..count {
        let id = format!("big-{index}");
        run(
            node,
            "FLOW.CREATE",
            &[
                ("id", Term::text(&id)),
                ("type", Term::text("big")),
                ("state", Term::text("waiting")),
                ("payload", Term::Bin(payload(index))),
                ("run_at_ms", Term::Int(9_000_000_000_000)),
            ],
        )?;
        let flow = run(node, "FLOW.GET", &[("id", Term::text(&id))])?;
        refs.push(flow.get(b"payload_ref").cloned().unwrap_or(Term::Nil));
    }
    Ok(refs)
}

fn read(node: &QueueNode, refs: &[Term]) -> TestResult<Term> {
    let max_bytes = Term::Int(i64::try_from(2 * BIG)?);
    run(
        node,
        "FLOW.VALUE.MGET",
        &[
            ("refs", Term::List(refs.to_vec())),
            ("max_bytes", max_bytes),
        ],
    )
}

fn member(path: &Path, id: u64) -> std::path::PathBuf {
    path.join(format!("n{id}"))
}

#[test]
fn every_member_moves_big_values_to_disk_and_a_snapshot_carries_their_bytes() -> TestResult {
    let path = directory("replica-big-values")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open_with(&path, id, &peers, (20, true))?);
    }
    let a = serving(&nodes, "probe-a")?;
    let mut followers = MEMBERS.iter().copied().filter(|id| *id != a);
    let (b, c) = (
        followers.next().ok_or("no b")?,
        followers.next().ok_or("no c")?,
    );
    // C misses what follows.
    drop(nodes.remove(&c));
    let refs = create_big(nodes.get(&a).ok_or("no a")?, 3)?;
    let payloads = Term::List((0..3).map(|index| Term::Bin(payload(index))).collect());
    // Each member up moves its own copies to disk.
    for id in [a, b] {
        wait_for_cold(&member(&path, id), u64::try_from(3 * BIG)?)?;
    }
    // B snapshots and drops its log.
    let first = batch(nodes.get(&a).ok_or("no a")?, "w1-", 40, 10)?;
    snapshotted(&path, b)?;
    // Without A, B leads, and C installs B's snapshot, which carries the
    // values' bytes read back from B's files; C moves them to its own.
    drop(nodes.remove(&a));
    nodes.insert(c, open_with(&path, c, &peers, (20, true))?);
    assert_eq!(serving(&nodes, "probe-b")?, b);
    assert_eq!(read(nodes.get(&b).ok_or("no b")?, &refs)?, payloads);
    wait_for_cold(&member(&path, c), u64::try_from(3 * BIG)?)?;
    let second = batch(nodes.get(&b).ok_or("no b")?, "w2-", 10, 2)?;
    assert_eq!(first.len() + second.len(), 12);
    // Without B, A lacks the second batch, so C leads, reading the values
    // from its own files.
    drop(nodes.remove(&b));
    nodes.insert(a, open_with(&path, a, &peers, (20, true))?);
    assert_eq!(serving(&nodes, "probe-c")?, c);
    assert_eq!(read(nodes.get(&c).ok_or("no c")?, &refs)?, payloads);
    Ok(())
}
