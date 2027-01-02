//! Real `QueueNode::complete_and_claim_packed` tests (ADR-036): single-shard
//! named partition, multi-shard auto partition, partial completion failure,
//! empty completions, durability across reopen, and a governed claim that
//! takes the running credit its own completion freed.

use std::sync::{Arc, Barrier, mpsc};
use std::time::Duration;

use wf_application::commands::flow::record::Include;
use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{
    BatchOutcomes, ClaimFlows, ClaimGovernance, CompleteAndClaimOutcome, CreateFlows, NewFlow,
    PackedCompleteFlows, PackedCompleteItem, QueueService, ServiceError,
};
use wf_node::composition::QueueNode;

use super::{TestResult, call, directory, open};

pub(super) fn run_complete_and_claim(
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
    // As long as `call` waits for every other answer.
    Ok(rx.recv_timeout(Duration::from_secs(30))??)
}

pub(super) type PackedItem<'a> = (&'a [u8], Option<&'a [u8]>, &'a [u8], u64);

pub(super) fn pack_completions(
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
        prefer: None,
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
            .map(|f| {
                (
                    f.id.as_slice(),
                    Some(f.partition.as_slice()),
                    f.lease_token.as_slice(),
                    f.fence,
                )
            })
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

fn term_map(entries: Vec<(&str, Term)>) -> Term {
    Term::Map(
        entries
            .into_iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value))
            .collect(),
    )
}

fn run_flow(node: &QueueNode, name: &str, entries: Vec<(&str, Term)>) -> TestResult<Term> {
    let command = flow::parse(name, &term_map(entries))?;
    Ok(call(|reply| node.execute(command, reply))??)
}

fn governed_claim(now: i64) -> TestResult<ClaimFlows> {
    let entries = vec![
        ("type", Term::text("tg")),
        ("state", Term::text("queued")),
        ("partition_key", Term::text("p")),
        ("worker", Term::text("w1")),
        ("limit", Term::Int(1)),
        ("now_ms", Term::Int(now)),
    ];
    Ok(flow::claim::parse("FLOW.CLAIM_DUE", &term_map(entries))?.request)
}

/// Rounds of complete-and-claim: enough that a release racing the claim shows.
const ROUNDS: i64 = 20;

#[test]
fn a_governed_claim_takes_the_running_credit_its_completion_freed() -> TestResult {
    let dir = directory("complete-and-claim-governed")?;
    {
        let node = open(&dir, 4)?;
        let running = term_map(vec![("running", term_map(vec![("limit", Term::Int(1))]))]);
        let policy = term_map(vec![(
            "queued",
            term_map(vec![("governance", term_map(vec![("limits", running)]))]),
        )]);
        run_flow(
            &node,
            "FLOW.POLICY.SET",
            vec![("type", Term::text("tg")), ("states", policy)],
        )?;
        for index in 0..=ROUNDS {
            run_flow(
                &node,
                "FLOW.CREATE",
                vec![
                    ("id", Term::text(&format!("g{index}"))),
                    ("type", Term::text("tg")),
                    ("partition_key", Term::text("p")),
                    ("run_at_ms", Term::Int(1_000)),
                    ("now_ms", Term::Int(1_000)),
                ],
            )?;
        }
        let first = governed_claim(1_001)?;
        let held = call(|reply| QueueService::claim(&node, first, reply))??;
        assert_eq!(held.len(), 1);
        // The running limit of one is spent: a plain claim is refused.
        let refused = governed_claim(1_002)?;
        assert!(call(|reply| QueueService::claim(&node, refused, reply))?.is_err());
        // Completing the held Flow frees its credit for the claim in the same call,
        // round after round.
        let mut current = held
            .first()
            .map(|job| (job.id.clone(), job.lease_token.clone(), job.fence))
            .ok_or("nothing held")?;
        for round in 0..ROUNDS {
            let (id, token, fence) = &current;
            let outcome = run_complete_and_claim(
                &node,
                pack_completions(Some(b"p"), &[(id, None, token, *fence)])?,
                governed_claim(1_003 + round)?,
            )?;
            assert_eq!(outcome.completed?, BatchOutcomes::AllOk(1));
            let next = outcome.claimed?;
            assert_eq!(next.len(), 1);
            current = next
                .items
                .first()
                .map(|item| {
                    (
                        next.item_id(item).to_vec(),
                        next.item_lease_token(item).to_vec(),
                        item.fence,
                    )
                })
                .ok_or("nothing claimed")?;
        }
    }
    std::fs::remove_dir_all(&dir)?;
    Ok(())
}

fn run_wall_clock_rounds(
    node: &QueueNode,
    barrier: &Barrier,
    thread_idx: usize,
    rounds: usize,
) -> Result<(), String> {
    let worker = format!("wc-worker-{thread_idx}");
    barrier.wait();
    for round in 0..rounds {
        if (thread_idx + round).is_multiple_of(3) {
            std::thread::sleep(Duration::from_millis(1));
        }
        let mut req = claim_spec(worker.as_bytes(), 2, None);
        req.flow_type = b"wall-clock-q".to_vec();
        let (tx, rx) = mpsc::channel();
        QueueService::claim(
            node,
            req,
            Box::new(move |res| {
                let _sent = tx.send(res);
            }),
        );
        match rx
            .recv_timeout(Duration::from_secs(5))
            .map_err(|err| format!("claim timeout: {err}"))?
        {
            Ok(_) | Err(ServiceError::Governance(_)) => {}
            Err(other) => {
                return Err(format!(
                    "unexpected error on t={thread_idx} r={round}: {other}"
                ));
            }
        }
    }
    Ok(())
}

#[test]
fn concurrent_wall_clock_governed_claims_never_regress_spend_timestamp() -> TestResult {
    let dir = directory("governed-wall-clock")?;
    {
        let node = Arc::new(open(&dir, 4)?);
        let running = term_map(vec![(
            "running",
            term_map(vec![
                ("limit", Term::Int(20)),
                ("enforcement", Term::text("approximate_global")),
            ]),
        )]);
        let states = term_map(vec![(
            "queued",
            term_map(vec![("governance", term_map(vec![("limits", running)]))]),
        )]);
        run_flow(
            &node,
            "FLOW.POLICY.SET",
            vec![("type", Term::text("wall-clock-q")), ("states", states)],
        )?;
        let flows: Vec<NewFlow> = (0..100)
            .map(|i| NewFlow {
                id: format!("wc-{i}").into_bytes(),
                partition: None,
                payload: Some(b"{}".to_vec()),
            })
            .collect();
        let _created = call(|reply| {
            node.create(
                CreateFlows {
                    flow_type: b"wall-clock-q".to_vec(),
                    state: b"queued".to_vec(),
                    run_at_ms: None,
                    priority: 0,
                    flows,
                },
                reply,
            );
        })??;
        let threads = 16_usize;
        let barrier = Arc::new(Barrier::new(threads));
        let mut handles = Vec::with_capacity(threads);
        for t in 0..threads {
            let node = Arc::clone(&node);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                run_wall_clock_rounds(&node, &barrier, t, 10)
            }));
        }
        for h in handles {
            h.join().map_err(|_| "worker thread panicked")??;
        }
    }
    std::fs::remove_dir_all(&dir)?;
    Ok(())
}

fn create_queued(node: &QueueNode, flows: Vec<NewFlow>) -> TestResult<usize> {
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
    Ok(created.len())
}

#[test]
fn fused_complete_and_claim_spills_short_claim_and_parks_when_blocking() -> TestResult {
    use wf_application::commands::queue::{Partition, shard_for_slot};

    let dir = directory("complete-and-claim-fused-short")?;
    {
        let node = Arc::new(open(&dir, 4)?);
        let p_a = b"p-a".to_vec();
        let shard_a = shard_for_slot(Partition::parse(&p_a).slot(), 4);
        let p_b = (0..64)
            .map(|i| format!("p-other-{i}").into_bytes())
            .find(|name| shard_for_slot(Partition::parse(name).slot(), 4) != shard_a)
            .ok_or("no distinct shard partition")?;

        let mut flows: Vec<NewFlow> = (0..3)
            .map(|i| NewFlow {
                id: format!("a-{i}").into_bytes(),
                partition: Some(p_a.clone()),
                payload: None,
            })
            .collect();
        flows.extend((0..4).map(|i| NewFlow {
            id: format!("b-{i}").into_bytes(),
            partition: Some(p_b.clone()),
            payload: None,
        }));
        assert_eq!(create_queued(&node, flows)?, 7);

        let first = call(|reply| node.claim(claim_spec(b"w1", 1, Some(&p_a)), reply))??;
        assert_eq!(first.len(), 1);
        let item = first.first().ok_or("missing first")?;
        let mut spill_req = claim_spec(b"w1", 5, None);
        spill_req.any_partition = true;
        let outcome = run_complete_and_claim(
            &node,
            pack_completions(
                Some(&p_a),
                &[(
                    item.id.as_slice(),
                    None,
                    item.lease_token.as_slice(),
                    item.fence,
                )],
            )?,
            spill_req,
        )?;
        assert_eq!(outcome.completed?, BatchOutcomes::AllOk(1));
        assert_eq!(outcome.claimed?.len(), 5);

        let mut last_req = claim_spec(b"w1", 2, None);
        last_req.any_partition = true;
        let last = call(|reply| node.claim(last_req, reply))??;
        assert_eq!(last.len(), 1);
        let last_item = last.first().ok_or("missing last")?;
        let last_part = last_item.partition.clone();
        let comp = pack_completions(
            Some(&last_part),
            &[(
                last_item.id.as_slice(),
                None,
                last_item.lease_token.as_slice(),
                last_item.fence,
            )],
        )?;
        let mut blocking_claim = claim_spec(b"w1", 1, Some(&last_part));
        blocking_claim.block_ms = Some(3_000);
        let (tx, rx) = mpsc::channel();
        node.complete_and_claim_packed(
            comp,
            blocking_claim,
            Box::new(move |res| {
                let _sent = tx.send(res);
            }),
        );
        std::thread::sleep(Duration::from_millis(30));
        let _woken_create = create_queued(
            &node,
            vec![NewFlow {
                id: b"b-late".to_vec(),
                partition: Some(last_part),
                payload: None,
            }],
        )?;
        let woken = rx.recv_timeout(Duration::from_secs(3))??;
        assert_eq!(woken.completed?, BatchOutcomes::AllOk(1));
        let claimed_late = woken.claimed?;
        assert_eq!(claimed_late.len(), 1);
        assert_eq!(claimed_late.item_id(&claimed_late.items[0]), b"b-late");
    }
    std::fs::remove_dir_all(&dir)?;
    Ok(())
}

#[test]
fn a_packed_claim_for_records_carries_the_attributes() -> TestResult {
    let dir = directory("packed-claim-attributes")?;
    {
        let node = open(&dir, 4)?;
        let model = term_map(vec![("model", Term::text("big"))]);
        let request = |flow_type: &str| {
            let mut request = claim_spec(b"w1", 2, Some(b"p"));
            request.flow_type = flow_type.into();
            request.records = Some(Include::default());
            request
        };
        for flow_type in ["claimed", "after"] {
            for (id, attributes) in [("tagged", Some(model.clone())), ("plain", None)] {
                let mut entries = vec![
                    ("id", Term::text(&format!("{flow_type}-{id}"))),
                    ("type", Term::text(flow_type)),
                    ("partition_key", Term::text("p")),
                ];
                entries.extend(attributes.map(|attributes| ("attributes", attributes)));
                run_flow(&node, "FLOW.CREATE", entries)?;
            }
        }
        let claimed = call(|reply| node.claim_due_packed(request("claimed"), reply))??;
        let nothing_done = pack_completions(None, &[])?;
        let after = run_complete_and_claim(&node, nothing_done, request("after"))?.claimed?;
        for flows in [claimed, after] {
            assert_eq!(flows.len(), 2);
            for item in &flows.items {
                let attributes = Term::decode(flows.item_attributes(item)).map(|(map, _)| map);
                let tagged = flows.item_id(item).ends_with(b"tagged");
                assert_eq!(attributes, tagged.then(|| model.clone()));
            }
        }
    }
    std::fs::remove_dir_all(&dir)?;
    Ok(())
}
