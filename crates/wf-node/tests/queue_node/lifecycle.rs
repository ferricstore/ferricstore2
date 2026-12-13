//! Create, claim and complete with the Elixir server's outcomes.

use std::sync::Arc;

use wf_application::commands::queue::{
    ByteSpan, PackedCompleteFlows, PackedCompleteItem, PackedCreateFlows, PackedCreateItem,
    QueueService, ServiceError,
};
use wf_domain::value::DomainError;
use wf_node::composition::QueueNodeConfig;
use wf_storage::log::WINDOW_BYTES;

use super::{
    TestResult, call, claim, claim_request, complete, completion, create, directory, open,
};

#[test]
fn a_flow_is_created_claimed_and_completed() -> TestResult {
    let directory = directory("lifecycle")?;
    let node = open(&directory, 4)?;
    assert_eq!(create(&node, &["f1"])?, vec![Ok(())]);
    let jobs = claim(&node, 10)?;
    assert_eq!(jobs.len(), 1);
    let job = jobs.first().ok_or("no job")?;
    assert_eq!(job.id, b"f1");
    assert!(job.partition.starts_with(b"__flow_auto__:"));
    assert_eq!(job.fence, 1);
    assert_eq!(job.run_state, b"queued");
    let token = String::from_utf8(job.lease_token.clone())?;
    let parts: Vec<&str> = token.split(':').collect();
    assert_eq!(
        (parts.first(), parts.last(), parts.len()),
        (Some(&"w1"), Some(&"1"), 3)
    );
    assert_eq!(
        claim(&node, 10)?,
        Vec::new(),
        "a running flow was claimed again"
    );
    assert_eq!(complete(&node, vec![completion(job)])?, vec![Ok(())]);
    assert_eq!(
        complete(&node, vec![completion(job)])?,
        vec![Ok(())],
        "repeat completion"
    );
    drop(node);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn refusals_carry_the_elixir_errors_per_item() -> TestResult {
    let directory = directory("refusals")?;
    let node = open(&directory, 4)?;
    assert_eq!(create(&node, &["a", "b"])?, vec![Ok(()), Ok(())]);
    assert_eq!(
        create(&node, &["c", "a"])?,
        vec![
            Ok(()),
            Err(ServiceError::Domain(DomainError::AlreadyExists))
        ]
    );
    let jobs = claim(&node, 10)?;
    assert_eq!(jobs.len(), 3);
    let first = jobs.first().ok_or("no job")?;
    let mut stale = completion(first);
    stale.lease_token = b"wrong".to_vec();
    let mut missing = completion(first);
    missing.id = b"missing".to_vec();
    assert_eq!(
        complete(&node, vec![stale, completion(first), missing])?,
        vec![
            Err(ServiceError::Domain(DomainError::StaleLease)),
            Ok(()),
            Err(ServiceError::Domain(DomainError::NotFound)),
        ]
    );
    drop(node);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn a_node_opens_in_a_data_directory_that_does_not_exist_yet() -> TestResult {
    let path = directory("lifecycle-fresh")?.join("data");
    let node = open(&path, 2)?;
    assert!(create(&node, &["f1"])?.iter().all(Result::is_ok));
    Ok(())
}

/// A replicated member's log keeps a window of entry bytes in memory (ADR-024):
/// the log's own while it leads and a smaller one while it follows. A node
/// that is not replicated has no such log to report.
#[test]
fn a_node_that_is_not_replicated_has_no_log_window_and_the_defaults_are_set() -> TestResult {
    let node = open(&directory("log-window-single")?, 2)?;
    assert_eq!(node.log_memory_bytes(), None);
    let defaults = QueueNodeConfig::default();
    assert_eq!(defaults.leader_log_window, WINDOW_BYTES);
    Ok(())
}

/// No bench has picked a smaller follower window yet (ADR-024), so a follower
/// keeps what a leader keeps and a node's memory is what it was before the
/// two windows existed. A measured follow-up changes this pin with the value.
#[test]
fn until_a_bench_picks_one_a_follower_keeps_the_window_a_leader_keeps() {
    let defaults = QueueNodeConfig::default();
    assert_eq!(defaults.follower_log_window, WINDOW_BYTES);
    assert_eq!(defaults.follower_log_window, defaults.leader_log_window);
}

fn push_span(slab: &mut Vec<u8>, bytes: &[u8]) -> ByteSpan {
    let start = u32::try_from(slab.len()).unwrap_or(u32::MAX);
    let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
    slab.extend_from_slice(bytes);
    ByteSpan::new(start, len)
}

fn packed_roundtrip(
    node: &impl QueueService,
    partition: Option<&[u8]>,
    count: usize,
    with_bodies: bool,
) -> TestResult {
    let mut create_buf = Vec::new();
    let flow_type = push_span(&mut create_buf, b"jobs");
    let state = push_span(&mut create_buf, b"queued");
    let batch_partition = partition.map(|bytes| push_span(&mut create_buf, bytes));
    let items: Vec<PackedCreateItem> = (0..count)
        .map(|i| {
            let prefix = if partition.is_some() { "part" } else { "auto" };
            let id = push_span(&mut create_buf, format!("{prefix}-{i}").as_bytes());
            let payload =
                with_bodies.then(|| push_span(&mut create_buf, format!("payload-{i}").as_bytes()));
            PackedCreateItem {
                id,
                partition: None,
                payload,
            }
        })
        .collect();
    let outcomes = call(|reply| {
        node.create_many_packed(
            PackedCreateFlows {
                data: Arc::from(create_buf),
                flow_type,
                state,
                partition: batch_partition,
                run_at_ms: None,
                priority: 0,
                items,
            },
            reply,
        );
    })??;
    assert_eq!(outcomes, vec![Ok(()); count]);
    let mut req = claim_request(count.saturating_add(8));
    if let Some(bytes) = partition {
        req.partitions = Some(vec![bytes.to_vec()]);
    }
    let claimed = call(|reply| node.claim_due_packed(req, reply))??;
    assert_eq!(claimed.len(), count);
    let mut done_buf = Vec::new();
    let done_partition = partition.map(|bytes| push_span(&mut done_buf, bytes));
    let done_items: Vec<PackedCompleteItem> = claimed
        .items
        .iter()
        .map(|item| PackedCompleteItem {
            id: push_span(&mut done_buf, claimed.item_id(item)),
            partition: None,
            lease_token: push_span(&mut done_buf, claimed.item_lease_token(item)),
            fence: item.fence,
            result: with_bodies.then(|| push_span(&mut done_buf, b"ok")),
        })
        .collect();
    let completed = call(|reply| {
        node.complete_many_packed(
            PackedCompleteFlows {
                data: Arc::from(done_buf),
                partition: done_partition,
                items: done_items,
            },
            reply,
        );
    })??;
    assert_eq!(completed, vec![Ok(()); count]);
    Ok(())
}

#[test]
fn packed_create_claim_complete_roundtrip_and_restart() -> TestResult {
    let directory = directory("lifecycle-packed")?;
    let node = open(&directory, 4)?;
    packed_roundtrip(&node, None, 20, true)?;
    packed_roundtrip(&node, Some(b"tenant-1"), 8, false)?;
    drop(node);
    let reopened = open(&directory, 4)?;
    let mut any_req = claim_request(32);
    any_req.any_partition = true;
    let after_restart = call(|reply| reopened.claim_due_packed(any_req, reply))??;
    assert!(after_restart.is_empty());
    drop(reopened);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}
