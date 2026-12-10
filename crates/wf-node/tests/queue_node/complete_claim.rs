//! Real `QueueNode::complete_and_claim_packed` tests (ADR-036): single-shard
//! named partition, multi-shard auto partition, partial completion failure,
//! empty completions, and durability across reopen.

use std::sync::{Arc, mpsc};
use std::time::Duration;

use wf_application::commands::queue::{
    BatchOutcomes, ClaimFlows, ClaimGovernance, CompleteAndClaimOutcome, CreateFlows, NewFlow,
    PackedCompleteFlows, PackedCompleteItem, QueueService,
};
use wf_node::composition::QueueNode;

use super::{TestResult, call, directory, open};

fn run_complete_and_claim(
    node: &QueueNode,
    completions: PackedCompleteFlows,
    request: ClaimFlows,
) -> TestResult<CompleteAndClaimOutcome> {
    let (tx, rx) = mpsc::channel();
    node.complete_and_claim_packed(
        completions,
        request,
        Box::new(move |result| {
            let _sent = tx.send(result);
        }),
    );
    Ok(rx.recv_timeout(Duration::from_secs(5))??)
}

type PackedItem<'a> = (&'a [u8], Option<&'a [u8]>, &'a [u8], u64);

fn pack_completions(
    partition: Option<&[u8]>,
    items: &[PackedItem<'_>],
) -> TestResult<PackedCompleteFlows> {
    let mut data = Vec::new();
    let mut push_bytes = |bytes: &[u8]| -> TestResult<wf_application::commands::queue::ByteSpan> {
        let start = u32::try_from(data.len())?;
        let len = u32::try_from(bytes.len())?;
        data.extend_from_slice(bytes);
        Ok(wf_application::commands::queue::ByteSpan::new(start, len))
    };
    let batch_partition = match partition {
        Some(bytes) => Some(push_bytes(bytes)?),
        None => None,
    };
    let mut packed_items = Vec::with_capacity(items.len());
    for &(id, item_part, token, fence) in items {
        let id = push_bytes(id)?;
        let item_part = match item_part {
            Some(bytes) => Some(push_bytes(bytes)?),
            None => None,
        };
        let lease_token = push_bytes(token)?;
        packed_items.push(PackedCompleteItem {
            id,
            partition: item_part,
            lease_token,
            fence,
            result: None,
        });
    }
    Ok(PackedCompleteFlows {
        data: Arc::from(data),
        partition: batch_partition,
        items: packed_items,
    })
}

fn claim_spec(worker: &[u8], limit: usize, partition: Option<&[u8]>) -> ClaimFlows {
    ClaimFlows {
        flow_type: b"jobs".to_vec(),
        states: vec![b"queued".to_vec()],
        worker: worker.to_vec(),
        lease_ms: 30_000,
        limit,
        priority: None,
        partitions: partition.map(|p| vec![p.to_vec()]),
        any_partition: false,
        reclaim: None,
        block_ms: None,
        cancellation: None,
        now_ms: None,
        records: None,
        governance: ClaimGovernance::default(),
    }
}

#[test]
fn complete_and_claim_single_and_multi_shard_round_trip() -> TestResult {
    let dir = directory("complete-and-claim")?;
    {
        let node = open(&dir, 4)?;
        let flows: Vec<NewFlow> = (0..12)
            .map(|i| NewFlow {
                id: format!("auto-{i}").into_bytes(),
                partition: None,
                payload: None,
            })
            .collect();
        let created = call(|reply| {
            node.create(
                CreateFlows {
                    flow_type: b"jobs".to_vec(),
                    state: b"queued".to_vec(),
                    run_at_ms: None,
                    priority: 0,
                    flows,
                },
                reply,
            );
        })??;
        assert_eq!(created.len(), 12);
        let first = call(|reply| node.claim(claim_spec(b"w1", 4, None), reply))??;
        assert_eq!(first.len(), 4);

        let comp_items: Vec<PackedItem<'_>> = first
            .iter()
            .map(|f| (f.id.as_slice(), Some(f.partition.as_slice()), f.lease_token.as_slice(), f.fence))
            .collect();
        let outcome = run_complete_and_claim(
            &node,
            pack_completions(None, &comp_items)?,
            claim_spec(b"w1", 4, None),
        )?;
        assert_eq!(outcome.completed?, BatchOutcomes::AllOk(4));
        let second = outcome.claimed?;
        assert_eq!(second.len(), 4);

        // Partial completion error (wrong token on first item) still claims remaining 4!
        let mut mixed_items: Vec<PackedItem<'_>> = second
            .items
            .iter()
            .enumerate()
            .map(|(idx, item)| {
                let tok = if idx == 0 {
                    b"wrong-token".as_slice()
                } else {
                    second.item_lease_token(item)
                };
                (
                    second.item_id(item),
                    Some(second.item_partition(item)),
                    tok,
                    item.fence,
                )
            })
            .collect();
        let outcome = run_complete_and_claim(
            &node,
            pack_completions(None, &mixed_items)?,
            claim_spec(b"w1", 4, None),
        )?;
        match outcome.completed? {
            BatchOutcomes::Items(results) => {
                assert_eq!(results.len(), 4);
                assert!(results[0].is_err());
                assert!(results[1..].iter().all(Result::is_ok));
            }
            BatchOutcomes::AllOk(_) => return Err("expected one completion failure".into()),
        }
        let third = outcome.claimed?;
        assert_eq!(third.len(), 4);

        // Empty completions still works as a claim.
        mixed_items.clear();
        let empty_outcome = run_complete_and_claim(
            &node,
            pack_completions(None, &mixed_items)?,
            claim_spec(b"w1", 4, None),
        )?;
        assert_eq!(empty_outcome.completed?, BatchOutcomes::AllOk(0));
        assert_eq!(empty_outcome.claimed?.len(), 0);
    }

    // Reopen and verify all durable transitions survived replay (0 due remaining).
    let reopened = open(&dir, 4)?;
    let remaining = call(|reply| reopened.claim(claim_spec(b"w2", 10, None), reply))??;
    assert_eq!(remaining.len(), 0);
    std::fs::remove_dir_all(&dir)?;
    Ok(())
}

#[test]
fn complete_and_claim_same_shard_named_partition() -> TestResult {
    let dir = directory("complete-and-claim-named")?;
    {
        let node = open(&dir, 4)?;
        let flows: Vec<NewFlow> = (0..6)
            .map(|i| NewFlow {
                id: format!("p-{i}").into_bytes(),
                partition: Some(b"orders".to_vec()),
                payload: None,
            })
            .collect();
        let created = call(|reply| {
            node.create(
                CreateFlows {
                    flow_type: b"jobs".to_vec(),
                    state: b"queued".to_vec(),
                    run_at_ms: None,
                    priority: 0,
                    flows,
                },
                reply,
            );
        })??;
        assert_eq!(created.len(), 6);
        let first = call(|reply| node.claim(claim_spec(b"w1", 3, Some(b"orders")), reply))??;
        assert_eq!(first.len(), 3);
        let comp_items: Vec<PackedItem<'_>> = first
            .iter()
            .map(|f| (f.id.as_slice(), None, f.lease_token.as_slice(), f.fence))
            .collect();
        let outcome = run_complete_and_claim(
            &node,
            pack_completions(Some(b"orders"), &comp_items)?,
            claim_spec(b"w1", 3, Some(b"orders")),
        )?;
        assert_eq!(outcome.completed?, BatchOutcomes::AllOk(3));
        assert_eq!(outcome.claimed?.len(), 3);
    }
    std::fs::remove_dir_all(&dir)?;
    Ok(())
}
