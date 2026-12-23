//! Crash-recovery replay, parity, and WAL size verification for compact delta
//! WAL records (`EXTEND_LEASE`, `TRANSITION`, `STEP_CONTINUE`, `RETRY`,
//! `FAIL`, `CANCEL`).

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{ClaimFlows, CreateFlows, NewFlow, QueueService};
use wf_node::composition::QueueNode;

use super::{TestResult, call, directory, log_bytes, open};

fn opts(entries: &[(&str, Term)]) -> Term {
    Term::Map(
        entries
            .iter()
            .map(|(k, v)| (k.as_bytes().to_vec(), v.clone()))
            .collect(),
    )
}

fn txt(s: &str) -> Term {
    Term::text(s)
}

fn field(rec: &Term, key: &str) -> Term {
    rec.get(key.as_bytes()).cloned().unwrap_or(Term::Nil)
}

fn exec(node: &QueueNode, name: &str, entries: &[(&str, Term)]) -> TestResult<Term> {
    let cmd = flow::parse(name, &opts(entries))?;
    Ok(call(|reply| node.execute(cmd, reply))??)
}

fn claim_one(node: &QueueNode, state: &str, part: &str) -> TestResult<(Vec<u8>, u64)> {
    let req = ClaimFlows {
        flow_type: b"wf".to_vec(),
        states: vec![state.as_bytes().to_vec()],
        worker: b"w1".to_vec(),
        lease_ms: 30_000,
        limit: 1,
        priority: None,
        partitions: Some(vec![part.as_bytes().to_vec()]),
        any_partition: false,
        prefer: None,
        reclaim: None,
        block_ms: None,
        cancellation: None,
        now_ms: None,
        records: None,
        governance: wf_application::commands::queue::ClaimGovernance::default(),
    };
    let claimed = call(|reply| node.claim(req, reply))??;
    assert_eq!(claimed.len(), 1);
    Ok((claimed[0].lease_token.clone(), claimed[0].fence))
}

fn seed_three_flows(node: &QueueNode, payload: &[u8]) -> TestResult {
    let flows = ["a", "b", "c"]
        .into_iter()
        .map(|id| NewFlow {
            id: id.as_bytes().to_vec(),
            partition: Some(b"p1".to_vec()),
            payload: Some(payload.to_vec()),
        })
        .collect();
    let req = CreateFlows {
        flow_type: b"wf".to_vec(),
        state: b"s1".to_vec(),
        run_at_ms: None,
        priority: 0,
        flows,
    };
    call(|reply| node.create(req, reply))??;
    Ok(())
}

fn run_delta_mutations(node: &QueueNode) -> TestResult {
    let (tok_a, fence_a) = claim_one(node, "s1", "p1")?;
    for _ in 0..20 {
        let reply = exec(
            node,
            "FLOW.EXTEND_LEASE",
            &[
                ("id", txt("a")),
                ("partition_key", txt("p1")),
                ("lease_token", Term::Bin(tok_a.clone())),
                ("fencing_token", Term::int(fence_a)),
                ("lease_ms", Term::Int(60_000)),
                ("return", txt("ok_on_success")),
            ],
        )?;
        assert_eq!(reply, txt("OK"));
    }
    let step = exec(
        node,
        "FLOW.STEP_CONTINUE",
        &[
            ("id", txt("a")),
            ("partition_key", txt("p1")),
            ("from_state", txt("s1")),
            ("to_state", txt("s2")),
            ("lease_token", Term::Bin(tok_a)),
            ("fencing_token", Term::int(fence_a)),
            ("lease_ms", Term::Int(60_000)),
            ("return", txt("jobs_compact")),
        ],
    )?;
    let Term::List(parts) = step else {
        return Err("expected compact step_continue list".into());
    };
    assert_eq!(parts.len(), 4);
    let Term::Bin(step_tok) = parts[2].clone() else {
        return Err("missing step lease_token".into());
    };
    let Term::Int(step_fence) = parts[3] else {
        return Err("missing step fence".into());
    };
    exec(
        node,
        "FLOW.TRANSITION",
        &[
            ("id", txt("a")),
            ("partition_key", txt("p1")),
            ("from_state", txt("running")),
            ("to_state", txt("s3")),
            ("lease_token", Term::Bin(step_tok)),
            ("fencing_token", Term::Int(step_fence)),
        ],
    )?;
    let (tok_b, fence_b) = claim_one(node, "s1", "p1")?;
    exec(
        node,
        "FLOW.RETRY",
        &[
            ("id", txt("b")),
            ("partition_key", txt("p1")),
            ("lease_token", Term::Bin(tok_b)),
            ("fencing_token", Term::int(fence_b)),
            ("run_at_ms", Term::Int(1)),
            ("error", txt("first-err")),
        ],
    )?;
    let (tok_b2, fence_b2) = claim_one(node, "s1", "p1")?;
    exec(
        node,
        "FLOW.FAIL",
        &[
            ("id", txt("b")),
            ("partition_key", txt("p1")),
            ("lease_token", Term::Bin(tok_b2)),
            ("fencing_token", Term::int(fence_b2)),
            ("error", txt("final-err")),
        ],
    )?;
    exec(
        node,
        "FLOW.CANCEL",
        &[
            ("id", txt("c")),
            ("partition_key", txt("p1")),
            ("fencing_token", Term::Int(0)),
            ("reason", txt("aborted")),
        ],
    )?;
    Ok(())
}

fn snapshot_node(node: &QueueNode) -> TestResult<[Term; 5]> {
    Ok([
        exec(
            node,
            "FLOW.GET",
            &[("id", txt("a")), ("partition_key", txt("p1"))],
        )?,
        exec(
            node,
            "FLOW.GET",
            &[("id", txt("b")), ("partition_key", txt("p1"))],
        )?,
        exec(
            node,
            "FLOW.GET",
            &[("id", txt("c")), ("partition_key", txt("p1"))],
        )?,
        exec(
            node,
            "FLOW.HISTORY",
            &[("id", txt("a")), ("partition_key", txt("p1"))],
        )?,
        exec(
            node,
            "FLOW.HISTORY",
            &[("id", txt("b")), ("partition_key", txt("p1"))],
        )?,
    ])
}

#[test]
fn delta_wal_keeps_log_tiny_and_replays_identically_across_shard_reopen() -> TestResult {
    let path = directory("delta-wal")?;
    let big_payload = vec![b'P'; 32 * 1024];
    let (before, before_err_ref);
    {
        let node = open(&path, 4)?;
        seed_three_flows(&node, &big_payload)?;
        let wal_after_create = log_bytes(&path)?;
        run_delta_mutations(&node)?;
        let delta_bytes = log_bytes(&path)?.saturating_sub(wal_after_create);
        assert!(
            delta_bytes < 32 * 1024,
            "expected compact delta WAL (< 32 KiB), got {delta_bytes} bytes"
        );
        before = snapshot_node(&node)?;
        before_err_ref = field(&before[1], "error_ref");
        assert!(matches!(before_err_ref, Term::Bin(ref r) if r.ends_with(b":v:e:b:5")));
    }
    let node = open(&path, 2)?;
    assert_eq!(snapshot_node(&node)?, before);
    let Term::Bin(ref final_ref) = before_err_ref else {
        return Err("missing final error_ref".into());
    };
    let old_ref = String::from_utf8(final_ref.clone())?.replace(":v:e:b:5", ":v:e:b:3");
    let mget = exec(
        &node,
        "FLOW.VALUE.MGET",
        &[(
            "refs",
            Term::List(vec![Term::Bin(old_ref.into_bytes()), before_err_ref]),
        )],
    )?;
    assert_eq!(mget, Term::List(vec![txt("first-err"), txt("final-err")]));
    Ok(())
}

#[test]
fn signal_delta_wal_keeps_log_tiny_and_replays_identically() -> TestResult {
    let path = directory("signal-delta-wal")?;
    let big_payload = vec![b'S'; 32 * 1024];
    let before;
    {
        let node = open(&path, 4)?;
        seed_three_flows(&node, &big_payload)?;
        let wal_after_create = log_bytes(&path)?;
        for i in 0..20 {
            let reply = exec(
                &node,
                "FLOW.SIGNAL",
                &[
                    ("id", txt("a")),
                    ("partition_key", txt("p1")),
                    ("signal", txt(&format!("ping-{i}"))),
                ],
            )?;
            assert_eq!(reply, txt("OK"));
        }
        let reply = exec(
            &node,
            "FLOW.SIGNAL",
            &[
                ("id", txt("a")),
                ("partition_key", txt("p1")),
                ("signal", txt("advance")),
                ("if_state", Term::List(vec![txt("s1")])),
                ("transition_to", txt("s2")),
                ("run_at_ms", Term::Int(1)),
            ],
        )?;
        assert_eq!(reply, txt("OK"));
        let delta_bytes = log_bytes(&path)?.saturating_sub(wal_after_create);
        assert!(
            delta_bytes < 32 * 1024,
            "expected compact signal delta WAL (< 32 KiB), got {delta_bytes} bytes"
        );
        before = [
            exec(
                &node,
                "FLOW.GET",
                &[("id", txt("a")), ("partition_key", txt("p1"))],
            )?,
            exec(
                &node,
                "FLOW.HISTORY",
                &[("id", txt("a")), ("partition_key", txt("p1"))],
            )?,
        ];
    }
    let node = open(&path, 2)?;
    let after = [
        exec(
            &node,
            "FLOW.GET",
            &[("id", txt("a")), ("partition_key", txt("p1"))],
        )?,
        exec(
            &node,
            "FLOW.HISTORY",
            &[("id", txt("a")), ("partition_key", txt("p1"))],
        )?,
    ];
    assert_eq!(after, before);
    let (_tok, fence) = claim_one(&node, "s2", "p1")?;
    assert_eq!(fence, 1);
    Ok(())
}

#[test]
fn signal_on_attributed_flow_updates_query_index() -> TestResult {
    let path = directory("signal-attr-index")?;
    let node = open(&path, 2)?;
    exec(
        &node,
        "FLOW.POLICY.SET",
        &[
            ("type", txt("wf")),
            ("indexed_attributes", Term::List(vec![txt("env")])),
        ],
    )?;
    exec(
        &node,
        "FLOW.CREATE",
        &[
            ("id", txt("attr-1")),
            ("type", txt("wf")),
            ("state", txt("s1")),
            ("partition_key", txt("p1")),
            ("attributes", opts(&[("env", txt("prod"))])),
        ],
    )?;
    exec(
        &node,
        "FLOW.SIGNAL",
        &[
            ("id", txt("attr-1")),
            ("partition_key", txt("p1")),
            ("signal", txt("wake")),
            ("if_state", Term::List(vec![txt("s1")])),
            ("transition_to", txt("s2")),
        ],
    )?;
    let page = exec(
        &node,
        "FLOW.QUERY",
        &[
            ("version", txt("FQL1")),
            (
                "query",
                txt(
                    "FROM runs WHERE partition_key = 'p1' AND type = 'wf' AND state = 's2' AND attribute.env = 'prod' ORDER BY updated_at_ms ASC LIMIT 10 RETURN RECORDS",
                ),
            ),
        ],
    )?;
    let Term::List(records) = field(&page, "records") else {
        return Err("expected records list".into());
    };
    assert_eq!(records.len(), 1);
    assert_eq!(field(&records[0], "id"), txt("attr-1"));
    Ok(())
}

fn snapshot_start_and_claim(node: &QueueNode) -> TestResult<[Term; 4]> {
    Ok([
        exec(
            node,
            "FLOW.GET",
            &[("id", txt("sc-pay")), ("partition_key", txt("p1"))],
        )?,
        exec(
            node,
            "FLOW.HISTORY",
            &[("id", txt("sc-pay")), ("partition_key", txt("p1"))],
        )?,
        exec(
            node,
            "FLOW.GET",
            &[("id", txt("sc-attr")), ("partition_key", txt("p1"))],
        )?,
        exec(
            node,
            "FLOW.GET",
            &[("id", txt("sc-tiny-0")), ("partition_key", txt("p1"))],
        )?,
    ])
}

fn seed_start_and_claim(node: &QueueNode) -> TestResult<(Vec<u8>, Term)> {
    for i in 0..20 {
        let reply = exec(
            node,
            "FLOW.START_AND_CLAIM",
            &[
                ("id", txt(&format!("sc-tiny-{i}"))),
                ("type", txt("wf")),
                ("initial_state", txt("s1")),
                ("partition_key", txt("p1")),
                ("worker", txt("w1")),
                ("lease_ms", Term::Int(60_000)),
                ("priority", Term::Int(2)),
            ],
        )?;
        if field(&reply, "state") != txt("running") || field(&reply, "priority") != Term::Int(2) {
            return Err("unexpected start_and_claim reply".into());
        }
    }
    let plain_reply = exec(
        node,
        "FLOW.START_AND_CLAIM",
        &[
            ("id", txt("sc-pay")),
            ("type", txt("wf")),
            ("initial_state", txt("s1")),
            ("partition_key", txt("p1")),
            ("worker", txt("w1")),
            ("lease_ms", Term::Int(60_000)),
            ("payload", txt("hello-start-claim")),
            ("priority", Term::Int(1)),
        ],
    )?;
    let Term::Bin(tok_plain) = field(&plain_reply, "lease_token") else {
        return Err("missing lease_token on plain start_and_claim".into());
    };
    let reclaim_reply = exec(
        node,
        "FLOW.START_AND_CLAIM",
        &[
            ("id", txt("sc-reclaim")),
            ("type", txt("wf")),
            ("initial_state", txt("s1")),
            ("partition_key", txt("p1")),
            ("worker", txt("w1")),
            ("lease_ms", Term::Int(1)),
            ("now_ms", Term::Int(100)),
        ],
    )?;
    exec(
        node,
        "FLOW.START_AND_CLAIM",
        &[
            ("id", txt("sc-attr")),
            ("type", txt("wf")),
            ("initial_state", txt("s1")),
            ("partition_key", txt("p1")),
            ("worker", txt("w1")),
            ("lease_ms", Term::Int(60_000)),
            ("attributes", opts(&[("env", txt("prod"))])),
        ],
    )?;
    Ok((tok_plain, field(&reclaim_reply, "lease_token")))
}

#[test]
fn start_and_claim_compact_wal_replays_identically_and_preserves_lease_and_fallbacks() -> TestResult
{
    let path = directory("start-and-claim-wal")?;
    let (before, tok_plain, tok_reclaim);
    {
        let node = open(&path, 4)?;
        let wal_start = log_bytes(&path)?;
        let (tok, reclaim_tok) = seed_start_and_claim(&node)?;
        let wal_bytes = log_bytes(&path)?.saturating_sub(wal_start);
        assert!(
            wal_bytes < 6_144,
            "expected compact tag-28 WAL (< 6 KiB), got {wal_bytes} bytes"
        );
        tok_plain = tok;
        tok_reclaim = reclaim_tok;
        let dup = exec(
            &node,
            "FLOW.START_AND_CLAIM",
            &[
                ("id", txt("sc-pay")),
                ("type", txt("wf")),
                ("initial_state", txt("s1")),
                ("partition_key", txt("p1")),
                ("worker", txt("w1")),
                ("lease_ms", Term::Int(60_000)),
            ],
        );
        assert!(dup.is_err());
        before = snapshot_start_and_claim(&node)?;
    }
    let node = open(&path, 2)?;
    assert_eq!(snapshot_start_and_claim(&node)?, before);
    let completed = exec(
        &node,
        "FLOW.COMPLETE",
        &[
            ("id", txt("sc-pay")),
            ("partition_key", txt("p1")),
            ("lease_token", Term::Bin(tok_plain)),
            ("fencing_token", Term::Int(1)),
            ("result", txt("done")),
            ("return", txt("ok_on_success")),
        ],
    )?;
    assert_eq!(completed, txt("OK"));
    let reclaimed = call(|reply| {
        node.claim(
            ClaimFlows {
                flow_type: b"wf".to_vec(),
                states: vec![b"s1".to_vec()],
                worker: b"w2".to_vec(),
                lease_ms: 30_000,
                limit: 1,
                priority: None,
                partitions: Some(vec![b"p1".to_vec()]),
                any_partition: false,
                prefer: None,
                reclaim: Some(1),
                block_ms: None,
                cancellation: None,
                now_ms: None,
                records: None,
                governance: wf_application::commands::queue::ClaimGovernance::default(),
            },
            reply,
        );
    })??;
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(reclaimed[0].id, b"sc-reclaim");
    assert_eq!(reclaimed[0].fence, 2);
    assert_ne!(Term::Bin(reclaimed[0].lease_token.clone()), tok_reclaim);
    Ok(())
}
