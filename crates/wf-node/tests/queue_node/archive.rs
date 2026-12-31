//! Finished Flows kept in a store after their retention (ADR-068), on a store
//! in memory.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use wf_application::commands::flow::Term;
use wf_node::composition::{ArchiveConfig, QueueNode};
use wf_ports::archive::PackStore;

use super::flow_release::{Answer, field, map, run, text};
use super::{TestResult, directory, open};

mod aside;
mod erase;
mod packs;
mod policy;
mod read;
mod restore;
mod status;
mod store;

use store::Store;

/// An archive in `store` with the classes `audit` and `cold`.
fn archive(store: &Arc<Store>) -> ArchiveConfig {
    ArchiveConfig {
        store: Arc::clone(store) as Arc<dyn PackStore>,
        prefix: "test".to_owned(),
        classes: vec!["audit".to_owned(), "cold".to_owned()],
        max_wait: Duration::from_hours(1),
        abandoned_after: Duration::from_mins(30),
    }
}

/// A node of two shards in `path` that archives to `store`.
fn archiving(path: &Path, store: &Arc<Store>) -> TestResult<QueueNode> {
    store.open_again();
    let mut node = open(path, 2)?;
    node.archive_to(archive(store))?;
    Ok(node)
}

/// The same that waits for nothing: a Flow goes as soon as it may.
fn at_once(path: &Path, store: &Arc<Store>) -> TestResult<QueueNode> {
    store.open_again();
    let mut node = open(path, 2)?;
    node.archive_to(ArchiveConfig {
        max_wait: Duration::from_millis(1),
        ..archive(store)
    })?;
    Ok(node)
}

/// Refused with these words.
fn says(answer: Answer) -> String {
    match answer {
        Ok(term) => format!("not refused: {term:?}"),
        Err(error) => error.to_string(),
    }
}

/// Sets the class of `flow_type`.
fn policy(node: &QueueNode, flow_type: &str, class: Term) -> TestResult {
    let entries = [("type", text(flow_type)), ("archive", class)];
    run(node, "FLOW.POLICY.SET", &entries)??;
    Ok(())
}

/// Runs Flow `id` of partition `p` to its end, to be kept for `retention_ms`.
fn finish(node: &QueueNode, flow_type: &str, id: &str, retention_ms: i64) -> TestResult {
    let retention = ("retention_ttl_ms", Term::Int(retention_ms));
    finish_in(node, flow_type, ("p", id), &[retention])
}

/// Runs Flow `id` of `partition`, created with `more`, to its end.
fn finish_in(
    node: &QueueNode,
    flow_type: &str,
    (partition, id): (&str, &str),
    more: &[(&str, Term)],
) -> TestResult {
    // The first of two options of a name counts.
    let mut start = more.to_vec();
    start.extend([
        ("id", text(id)),
        ("type", text(flow_type)),
        ("initial_state", text("work")),
        ("partition_key", text(partition)),
        ("payload", text("what it is about")),
        ("worker", text("w")),
        ("lease_ms", Term::Int(60_000)),
    ]);
    let leased = run(node, "FLOW.START_AND_CLAIM", &start)??;
    let done = [
        ("id", text(id)),
        ("partition_key", text(partition)),
        ("lease_token", field(&leased, "lease_token")),
        ("fencing_token", field(&leased, "fencing_token")),
        ("result", text("what came of it")),
    ];
    run(node, "FLOW.COMPLETE", &done)??;
    Ok(())
}
