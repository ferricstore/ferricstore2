//! Deterministic unit tests for `FetchGuard`, fair-share cache refill caps,
//! and `CreditWaiters` FIFO wakeup semantics.

#[cfg(test)]
mod suite {
    use std::sync::{Arc, Weak, mpsc};

    use wf_application::commands::queue::{
        Cancellation, ClaimFlows, ClaimGovernance, ClaimedFlow, ServiceError,
    };

    use super::super::cache::{self, Acquire};
    use super::super::claim_run::GovernedRun;
    use super::super::park::{Blocking, ParkedGoverned};
    use super::super::waiters::{CreditWaiters, ParkOutcome};
    use super::super::{AutoLease, Cache, Governed};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
    type ClaimBatch = Result<Vec<ClaimedFlow>, ServiceError>;

    fn unit_request(limit: usize, cancellation: Option<Cancellation>) -> ClaimFlows {
        ClaimFlows {
            flow_type: b"unit".to_vec(),
            states: vec![b"queued".to_vec()],
            worker: b"w".to_vec(),
            lease_ms: 30_000,
            limit,
            priority: None,
            partitions: None,
            any_partition: false,
            reclaim: None,
            block_ms: Some(0),
            cancellation,
            now_ms: Some(1_000),
            records: None,
            governance: ClaimGovernance::default(),
        }
    }

    fn unit_run(
        cache: &Cache,
        governed: Governed,
        limit: usize,
    ) -> (Box<GovernedRun>, mpsc::Receiver<ClaimBatch>) {
        let (tx, rx) = mpsc::channel();
        let run = GovernedRun::for_unit_test(
            Arc::clone(cache),
            unit_request(limit, None),
            governed,
            1_000,
            Box::new(move |result| {
                let _sent = tx.send(result);
            }),
        );
        (run, rx)
    }

    fn unit_parked(
        cache: &Cache,
        cancellation: Option<Cancellation>,
    ) -> (ParkedGoverned, mpsc::Receiver<ClaimBatch>) {
        let (tx, rx) = mpsc::channel();
        let task = ParkedGoverned {
            router: Weak::new(),
            cache: Arc::clone(cache),
            request: unit_request(1, cancellation),
            governed: None,
            blocking: Blocking::Forever,
            reply: Box::new(move |result| {
                let _sent = tx.send(result);
            }),
        };
        (task, rx)
    }

    #[test]
    fn fetch_guard_drop_clears_in_flight_and_fails_queued_waiters() -> TestResult {
        let cache = Cache::default();
        let make_gov = || Governed {
            scope: b"scope-guard".to_vec(),
            shard_id: 0,
            strict: false,
            auto: None,
        };
        let (leader, leader_rx) = unit_run(&cache, make_gov(), 1);
        let Acquire::Fetch(guard, chunk) = cache::acquire(&cache, leader) else {
            return Err("expected Acquire::Fetch for leader".into());
        };
        assert_eq!(chunk, 4);

        let (w1, w1_rx) = unit_run(&cache, make_gov(), 1);
        let (w2, w2_rx) = unit_run(&cache, make_gov(), 1);
        assert!(matches!(cache::acquire(&cache, w1), Acquire::Queued));
        assert!(matches!(cache::acquire(&cache, w2), Acquire::Queued));

        // Dropping an unfinished FetchGuard must clear in_flight and resolve
        // leader plus every queued waiter with ServiceError::Unavailable.
        drop(guard);
        assert_eq!(leader_rx.try_recv(), Ok(Err(ServiceError::Unavailable)));
        assert_eq!(w1_rx.try_recv(), Ok(Err(ServiceError::Unavailable)));
        assert_eq!(w2_rx.try_recv(), Ok(Err(ServiceError::Unavailable)));

        // The slot is not wedged: the next caller acquires Fetch cleanly.
        let (next, _next_rx) = unit_run(&cache, make_gov(), 1);
        let Acquire::Fetch(next_guard, _) = cache::acquire(&cache, next) else {
            return Err("slot remained wedged after FetchGuard drop".into());
        };
        assert!(next_guard.disarm().is_some());
        let _aborted = cache::abort_fetch(&cache, b"scope-guard", 0);
        Ok(())
    }

    #[test]
    fn cache_caps_policy_refill_chunk_to_shard_fair_share() -> TestResult {
        // 16-shard node with limit = 100 -> fair_share = 100 / 16 = 6.
        let cache = Cache::default();
        let auto_gov = |shard_id: u64, limit: u64, shards: u64| Governed {
            scope: b"flow-running:shared".to_vec(),
            shard_id,
            strict: false,
            auto: Some(AutoLease {
                lease_size: 4,
                limit,
                shards,
                config_version: Some(1),
            }),
        };

        let mut total_chunks = 0_u64;
        for shard_id in 0..16_u64 {
            let (run, _rx) = unit_run(&cache, auto_gov(shard_id, 100, 16), 4);
            let Acquire::Fetch(guard, chunk) = cache::acquire(&cache, run) else {
                return Err("expected Acquire::Fetch capped at fair share 6".into());
            };
            assert_eq!(chunk, 6);
            total_chunks = total_chunks.saturating_add(chunk);
            for _ in 0..6 {
                let (waiter, _wrx) = unit_run(&cache, auto_gov(shard_id, 100, 16), 4);
                assert!(matches!(cache::acquire(&cache, waiter), Acquire::Queued));
            }
            let Some((cache_ref, leader)) = guard.disarm() else {
                return Err("disarm failed".into());
            };
            let ids = (0..4)
                .map(|i| format!("r-{shard_id}-{i}").into_bytes())
                .collect();
            let fulfilled = cache::complete_fetch(&cache_ref, leader, ids, 60_000);
            assert_eq!(fulfilled.ready.len(), 1);
            let Some((next_guard, next_batch)) = fulfilled.next else {
                return Err("expected coalesced next batch".into());
            };
            assert_eq!(next_batch, 6);
            let _disarmed = next_guard.disarm();
            let _cleaned = cache::abort_fetch(&cache, b"flow-running:shared", shard_id);
        }
        assert!(total_chunks <= 100, "16 shards asked {total_chunks} > 100");

        let (tiny, _rx) = unit_run(&cache, auto_gov(0, 4, 4), 1);
        assert!(matches!(cache::acquire(&cache, tiny), Acquire::Direct(_)));

        let (large, _rx) = unit_run(&cache, auto_gov(0, 10_000, 16), 4);
        let Acquire::Fetch(large_guard, large_chunk) = cache::acquire(&cache, large) else {
            return Err("expected full 4x prefetch for large limit".into());
        };
        assert_eq!(large_chunk, 16);
        let _disarmed = large_guard.disarm();
        Ok(())
    }

    #[test]
    fn credit_waiters_skips_cancelled_without_spending_wakeup_budget() {
        let waiters = CreditWaiters::default();
        let cache = Cache::default();
        let scope = b"flow-running:fifo";
        let epoch = waiters.epoch(scope, 0);

        let cancelled_token = Cancellation::new();
        let (t1, r1) = unit_parked(&cache, Some(cancelled_token.clone()));
        let (t2, r2) = unit_parked(&cache, Some(Cancellation::new()));
        let (t3, r3) = unit_parked(&cache, Some(Cancellation::new()));

        assert!(matches!(
            waiters.park(scope, 0, epoch, Some(cancelled_token.clone()), t1),
            ParkOutcome::Parked { .. }
        ));
        assert!(matches!(
            waiters.park(scope, 0, epoch, None, t2),
            ParkOutcome::Parked { .. }
        ));
        assert!(matches!(
            waiters.park(scope, 0, epoch, None, t3),
            ParkOutcome::Parked { .. }
        ));
        assert_eq!(waiters.len(), 3);

        // Cancel waiter 1 before releasing 1 credit: waiter 1 resolves as empty
        // (Cancelled), waiter 2 gets the 1 wakeup (Unavailable because Weak::new),
        // and waiter 3 stays parked!
        cancelled_token.cancel();
        waiters.released(scope, 0, 1, 0);
        assert_eq!(r1.try_recv(), Ok(Ok(Vec::new())));
        assert_eq!(r2.try_recv(), Ok(Err(ServiceError::Unavailable)));
        assert!(r3.try_recv().is_err());
        assert_eq!(waiters.len(), 1);

        // A stale seen_epoch triggers immediate RetryNow so in-flight releases
        // can never cause a lost wakeup.
        let (t4, _r4) = unit_parked(&cache, None);
        assert!(matches!(
            waiters.park(scope, 0, epoch, None, t4),
            ParkOutcome::RetryNow(_)
        ));
    }
}
