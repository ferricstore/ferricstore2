//! Fairness, single-probe, sharding, and policy-invalidation tests for
//! 1,000-worker governed claim scaling (Wave 11F).

mod e2e;

use std::collections::HashSet;
use std::sync::{Arc, Weak, mpsc};

use wf_application::commands::flow::policy::{self, Installed};
use wf_application::commands::flow::{self, FlowCommand, Term};
use wf_application::commands::queue::{Cancellation, ClaimFlows, ClaimGovernance};

use super::cache::stripe_index;
use super::park::{Blocking, ParkedGoverned};
use super::running::{self, Running};
use super::waiters::{CreditWaiters, ParkIfQueued, ParkOutcome};
use super::{Cache, ClaimReply};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn claim_req(
    flow_type: &str,
    worker: &str,
    block_ms: Option<u64>,
    cancellation: Option<Cancellation>,
) -> ClaimFlows {
    ClaimFlows {
        flow_type: flow_type.as_bytes().to_vec(),
        states: vec![b"queued".to_vec()],
        worker: worker.as_bytes().to_vec(),
        lease_ms: 30_000,
        limit: 1,
        priority: None,
        partitions: None,
        any_partition: false,
        prefer: None,
        reclaim: None,
        block_ms,
        cancellation,
        now_ms: None,
        records: None,
        governance: ClaimGovernance::default(),
    }
}

fn parked_with_tag(
    cache: &Cache,
    tag: &'static str,
    tx: mpsc::Sender<&'static str>,
    cancel: Option<Cancellation>,
) -> ParkedGoverned {
    ParkedGoverned::new(
        Weak::new(),
        Arc::clone(cache),
        claim_req("scale-q", tag, Some(0), cancel),
        None,
        Blocking::Forever,
        ClaimReply::Unpacked(Box::new(move |_| {
            let _sent = tx.send(tag);
        })),
    )
}

fn term_map(entries: Vec<(&str, Term)>) -> Term {
    Term::Map(
        entries
            .into_iter()
            .map(|(k, v)| (k.as_bytes().to_vec(), v))
            .collect(),
    )
}

fn policy_states(limit: Option<i64>) -> Term {
    match limit {
        Some(cap) => term_map(vec![(
            "queued",
            term_map(vec![(
                "governance",
                term_map(vec![(
                    "limits",
                    term_map(vec![(
                        "running",
                        term_map(vec![
                            ("limit", Term::Int(cap)),
                            ("enforcement", Term::text("strict_global")),
                        ]),
                    )]),
                )]),
            )]),
        )]),
        None => term_map(vec![]),
    }
}

#[test]
fn sharded_cache_maps_64_shards_of_same_scope_to_distinct_stripes() {
    let scope = b"flow-running:hot-queue";
    let stripes: HashSet<usize> = (0..64_u64).map(|s| stripe_index(scope, s)).collect();
    assert_eq!(stripes.len(), 64);
}

#[test]
fn single_probe_arms_only_head_and_promotes_on_remove_and_release() -> TestResult {
    let waiters = CreditWaiters::default();
    let cache = Cache::default();
    let scope = b"flow-running:probe";
    let (tx, rx) = mpsc::channel();

    let ParkOutcome::Parked {
        id: id1,
        arm_timer: arm1,
        ..
    } = waiters.park(
        scope,
        0,
        None,
        None,
        parked_with_tag(&cache, "w1", tx.clone(), None),
    )
    else {
        return Err("expected w1 parked".into());
    };
    let ParkOutcome::Parked {
        arm_timer: arm2, ..
    } = waiters.park(
        scope,
        0,
        None,
        None,
        parked_with_tag(&cache, "w2", tx.clone(), None),
    )
    else {
        return Err("expected w2 parked".into());
    };
    let ParkOutcome::Parked {
        arm_timer: arm3, ..
    } = waiters.park(
        scope,
        0,
        None,
        None,
        parked_with_tag(&cache, "w3", tx, None),
    )
    else {
        return Err("expected w3 parked".into());
    };
    assert!(arm1 && !arm2 && !arm3);
    assert_eq!((waiters.len(), waiters.armed_timer_count()), (3, 1));

    waiters.remove_and_promote(None, scope, 0, id1);
    assert_eq!((waiters.len(), waiters.armed_timer_count()), (2, 1));

    waiters.released(None, scope, 0, 1, 0);
    assert_eq!(rx.try_recv(), Ok("w2"));
    assert_eq!((waiters.len(), waiters.armed_timer_count()), (1, 1));
    Ok(())
}

#[test]
fn fifo_no_barge_and_orig_id_preserves_head_rank() -> TestResult {
    let waiters = CreditWaiters::default();
    let cache = Cache::default();
    let scope = b"flow-running:fair";
    let (tx, rx) = mpsc::channel();

    assert!(matches!(
        waiters.park_if_queued(
            scope,
            0,
            None,
            parked_with_tag(&cache, "fresh", tx.clone(), None),
        ),
        ParkIfQueued::NotQueued(_)
    ));
    let ParkOutcome::Parked { id: id1, .. } = waiters.park(
        scope,
        0,
        None,
        None,
        parked_with_tag(&cache, "w1", tx.clone(), None),
    ) else {
        return Err("expected w1 parked".into());
    };
    let ParkOutcome::Parked { .. } = waiters.park(
        scope,
        0,
        None,
        None,
        parked_with_tag(&cache, "w2", tx.clone(), None),
    ) else {
        return Err("expected w2 parked".into());
    };
    assert!(matches!(
        waiters.park_if_queued(
            scope,
            0,
            None,
            parked_with_tag(&cache, "w3", tx.clone(), None),
        ),
        ParkIfQueued::Parked {
            arm_timer: false,
            ..
        }
    ));

    waiters.released(None, scope, 0, 1, 0);
    assert_eq!(rx.try_recv(), Ok("w1"));
    let mut repark = parked_with_tag(&cache, "w1-retry", tx, None);
    repark.orig_id = Some(id1);
    assert!(matches!(
        waiters.park_with_id(scope, 0, None, None, repark),
        ParkOutcome::Parked { id, .. } if id == id1
    ));

    waiters.released(None, scope, 0, 3, 0);
    assert_eq!(rx.try_recv(), Ok("w1-retry"));
    assert_eq!(rx.try_recv(), Ok("w2"));
    assert_eq!(rx.try_recv(), Ok("w3"));
    assert_eq!(waiters.len(), 0);
    Ok(())
}

#[test]
fn global_fifo_sibling_wakes_follow_arrival_order_across_shards() {
    let waiters = CreditWaiters::default();
    let cache = Cache::default();
    let scope = b"flow-running:siblings";
    let (tx, rx) = mpsc::channel();

    for (shard, label) in [
        (0, "s0-1"),
        (1, "s1-2"),
        (2, "s2-3"),
        (0, "s0-4"),
        (1, "s1-5"),
    ] {
        let _ = waiters.park(
            scope,
            shard,
            None,
            None,
            parked_with_tag(&cache, label, tx.clone(), None),
        );
    }
    waiters.released_batch(None, scope, &[(9, 0)], 3);
    assert_eq!(rx.try_recv(), Ok("s0-1"));
    assert_eq!(rx.try_recv(), Ok("s1-2"));
    assert_eq!(rx.try_recv(), Ok("s2-3"));
    assert!(rx.try_recv().is_err());
    assert_eq!((waiters.len(), waiters.free_in_flight(scope)), (2, 0));

    waiters.released_batch(None, scope, &[(9, 0)], 2);
    assert_eq!(rx.try_recv(), Ok("s0-4"));
    assert_eq!(rx.try_recv(), Ok("s1-5"));
    assert_eq!(waiters.len(), 0);
}

#[test]
fn running_policy_bloom_and_add_update_remove_readd() -> TestResult {
    let running = Running::default();
    let build = |flow_type: &str, limit: Option<i64>, generation: u64| -> TestResult<Installed> {
        let cmd = flow::parse(
            "FLOW.POLICY.SET",
            &term_map(vec![
                ("type", Term::text(flow_type)),
                ("states", policy_states(limit)),
            ]),
        )?;
        let FlowCommand::PolicySet(set) = cmd else {
            return Err("expected PolicySet".into());
        };
        let attrs = policy::merge(None, &set.patch, true);
        let normalized = policy::normalize(&attrs)?;
        Ok(Installed::new(set.flow_type, generation, normalized)?)
    };

    let gov_req = claim_req("gov-type", "w1", None, None);
    let plain_req = claim_req("plain-type", "w1", None, None);
    assert!(!running::is_governed(&running, &gov_req));
    assert!(!running::is_governed(&running, &plain_req));

    assert!(running::install(&running, &build("gov-type", Some(5), 1)?));
    assert!(running::is_governed(&running, &gov_req));
    assert!(!running::is_governed(&running, &plain_req));
    assert_eq!(
        running::governed(&running, &gov_req, 4).and_then(|g| g.auto.map(|a| a.limit)),
        Some(5)
    );
    assert!(running::install(&running, &build("gov-type", Some(20), 2)?));
    assert_eq!(
        running::governed(&running, &gov_req, 4).and_then(|g| g.auto.map(|a| a.limit)),
        Some(20)
    );
    assert!(!running::install(&running, &build("gov-type", None, 3)?));
    assert!(!running::is_governed(&running, &gov_req));
    assert!(running::install(&running, &build("gov-type", Some(3), 4)?));
    assert!(running::is_governed(&running, &gov_req));
    Ok(())
}
