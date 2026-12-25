//! Deterministic unit tests for `FetchGuard`, the cache's refill caps,
//! and `CreditWaiters` FIFO wakeup semantics.

#[cfg(test)]
mod suite {
    use std::sync::{Arc, Weak, mpsc};

    use wf_application::commands::queue::{
        Cancellation, ClaimFlows, ClaimGovernance, ClaimedFlow, ServiceError,
    };

    use super::super::cache::{self, Acquire, FulfilledNext};
    use super::super::claim_run::GovernedRun;
    use super::super::park::{Blocking, ParkedGoverned};
    use super::super::waiters::{CreditWaiters, ParkOutcome};
    use super::super::{AutoLease, Cache, ClaimReply, Governed, SpendReply};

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
            prefer: None,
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
            ClaimReply::Unpacked(Box::new(move |result| {
                let _sent = tx.send(result);
            })),
        );
        (run, rx)
    }

    fn unit_parked(
        cache: &Cache,
        cancellation: Option<Cancellation>,
    ) -> (ParkedGoverned, mpsc::Receiver<ClaimBatch>) {
        let (tx, rx) = mpsc::channel();
        let task = ParkedGoverned::new(
            Weak::new(),
            Arc::clone(cache),
            unit_request(1, cancellation),
            None,
            Blocking::Forever,
            ClaimReply::Unpacked(Box::new(move |result| {
                let _sent = tx.send(result);
            })),
        );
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

    fn running_limit(limit: u64) -> Governed {
        Governed {
            scope: b"flow-running:shared".to_vec(),
            shard_id: 0,
            strict: false,
            auto: Some(AutoLease {
                lease_size: 4,
                limit,
                config_version: Some(1),
            }),
        }
    }

    #[test]
    fn a_fetch_asks_for_what_waits_and_never_for_more_than_the_limit() -> TestResult {
        for (limit, ahead, leased) in [(6, 6, 6), (100, 16, 28)] {
            let cache = Cache::default();
            let (run, _rx) = unit_run(&cache, running_limit(limit), 4);
            let Acquire::Fetch(guard, chunk) = cache::acquire(&cache, run) else {
                return Err("expected the first claim to fetch".into());
            };
            assert_eq!(chunk, ahead);
            for _ in 0..6 {
                let (waiter, _wrx) = unit_run(&cache, running_limit(limit), 4);
                assert!(matches!(cache::acquire(&cache, waiter), Acquire::Queued));
            }
            let leader_ref = guard.run().ok_or("missing leader")?;
            assert_eq!(cache::lease_amount_for_fetch(&cache, leader_ref), leased);
            // With 24 available for the claims that wait, one round trip
            // serves them all.
            assert_eq!(cache::spend_batch_after_lease(&cache, leader_ref, 24), 24);
            let Some((cache_ref, leader)) = guard.disarm() else {
                return Err("disarm failed".into());
            };
            let fulfilled = cache::complete_fetch(
                &cache_ref,
                leader,
                SpendReply {
                    ids: (0..4).map(|i| vec![i]).collect(),
                    expires: 60_000,
                    lease_available: 24,
                    owner_free: 0,
                },
            );
            assert_eq!(fulfilled.ready.len(), 1);
            let FulfilledNext::Spend(next_guard, next_batch) = fulfilled.next else {
                return Err("expected demand-sized next spend batch".into());
            };
            assert_eq!(next_batch, 24);
            let _disarmed = next_guard.disarm();
        }
        Ok(())
    }

    #[test]
    fn complete_fetch_coalesces_lease_when_free_and_falls_back_when_exhausted() -> TestResult {
        let cache = Cache::default();
        // When lease_available == 0 and owner_free > 0, complete_fetch keeps
        // single-flight armed and triggers one coalesced lease; when both are
        // 0 it falls back immediately without wasted bisection.
        let (l1, _r1) = unit_run(&cache, running_limit(100), 4);
        let Acquire::Fetch(g1, _) = cache::acquire(&cache, l1) else {
            return Err("expected fetch".into());
        };
        let (w1, _wr1) = unit_run(&cache, running_limit(100), 4);
        assert!(matches!(cache::acquire(&cache, w1), Acquire::Queued));
        let Some((cache_ref, leader1)) = g1.disarm() else {
            return Err("disarm failed".into());
        };
        let need_lease = cache::complete_fetch(
            &cache_ref,
            leader1,
            SpendReply {
                ids: (0..4).map(|i| vec![i]).collect(),
                expires: 60_000,
                lease_available: 0,
                owner_free: 20,
            },
        );
        let FulfilledNext::Lease(lease_guard) = need_lease.next else {
            return Err("expected single-flight FulfilledNext::Lease".into());
        };
        let Some((cache_ref, leader2)) = lease_guard.disarm() else {
            return Err("disarm failed".into());
        };
        let (w2, _wr2) = unit_run(&cache, running_limit(100), 4);
        assert!(matches!(cache::acquire(&cache, w2), Acquire::Queued));
        let exhausted = cache::complete_fetch(
            &cache_ref,
            leader2,
            SpendReply {
                ids: (0..4).map(|i| vec![i]).collect(),
                expires: 60_000,
                lease_available: 0,
                owner_free: 0,
            },
        );
        assert!(matches!(exhausted.next, FulfilledNext::None));
        assert_eq!(exhausted.fallback.len(), 1);

        // Policy auto limits stay single-flight even when a claim takes the whole limit.
        let (tiny, _rx) = unit_run(&cache, running_limit(1), 1);
        let Acquire::Fetch(tiny_guard, tiny_chunk) = cache::acquire(&cache, tiny) else {
            return Err("expected single-flight fetch for auto limit".into());
        };
        assert_eq!(tiny_chunk, 1);
        let _disarmed = tiny_guard.disarm();
        let _cleaned = cache::abort_fetch(&cache, b"flow-running:shared", 0);

        let (large, _rx) = unit_run(&cache, running_limit(10_000), 4);
        let Acquire::Fetch(large_guard, large_chunk) = cache::acquire(&cache, large) else {
            return Err("expected full 4x prefetch for large limit".into());
        };
        assert_eq!(large_chunk, 16);
        let _disarmed = large_guard.disarm();
        Ok(())
    }

    /// Has a claim of `amount` fetch the credits `ids`.
    fn fetch(cache: &Cache, amount: usize, ids: Vec<Vec<u8>>) -> TestResult<cache::Fulfilled> {
        let (run, _rx) = unit_run(cache, running_limit(100), amount);
        let Acquire::Fetch(guard, _) = cache::acquire(cache, run) else {
            return Err("expected a fetch".into());
        };
        let (cache, leader) = guard.disarm().ok_or("disarm failed")?;
        let reply = SpendReply {
            ids,
            expires: 60_000,
            lease_available: 0,
            owner_free: 0,
        };
        Ok(cache::complete_fetch(&cache, leader, reply))
    }

    /// A lease can end while a fetch is on its way, by a clock ahead of the
    /// fetch's own: the credits kept until then were its, and are not good for as
    /// long as those of the lease that follows.
    #[test]
    fn credits_of_a_lease_that_ended_are_not_kept_with_those_of_the_next() -> TestResult {
        let ids = |generation: u64, batch: &str, amount: u64| -> Vec<Vec<u8>> {
            (1..=amount)
                .map(|index| format!("flr1:{generation}:{batch}:{index}").into_bytes())
                .collect()
        };
        for (generation, kept) in [(1, 4), (2, 0)] {
            let cache = Cache::default();
            // Four are left over, too few for the claim that comes next.
            let first = fetch(&cache, 1, ids(1, "first", 5))?;
            assert_eq!((first.cached_remaining, first.lapsed.len()), (4, 0));
            let next = fetch(&cache, 5, ids(generation, "next", 7))?;
            assert_eq!(next.cached_remaining, 2 + kept, "generation {generation}");
            assert_eq!(next.lapsed.len(), 4 - kept, "generation {generation}");
        }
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
            waiters.park(scope, 0, Some(epoch), Some(cancelled_token.clone()), t1),
            ParkOutcome::Parked { .. }
        ));
        assert!(matches!(
            waiters.park(scope, 0, Some(epoch), None, t2),
            ParkOutcome::Parked { .. }
        ));
        assert!(matches!(
            waiters.park(scope, 0, Some(epoch), None, t3),
            ParkOutcome::Parked { .. }
        ));
        assert!(waiters.has_waiters(scope, 0));
        assert_eq!(waiters.len(), 3);

        // Cancel waiter 1 before releasing 1 credit: waiter 1 resolves as empty
        // (Cancelled), waiter 2 gets the 1 wakeup (Unavailable because Weak::new),
        // and waiter 3 stays parked!
        cancelled_token.cancel();
        waiters.released(None, scope, 0, 1, 0);
        assert_eq!(r1.try_recv(), Ok(Ok(Vec::new())));
        assert_eq!(r2.try_recv(), Ok(Err(ServiceError::Unavailable)));
        assert!(r3.try_recv().is_err());
        assert_eq!(waiters.len(), 1);

        // A stale seen_epoch triggers immediate RetryNow once, while `None`
        // parks unconditionally to prevent spin loops under sustained churn.
        let (t4, _r4) = unit_parked(&cache, None);
        assert!(matches!(
            waiters.park(scope, 0, Some(epoch), None, t4),
            ParkOutcome::RetryNow(_)
        ));
        let (t5, _r5) = unit_parked(&cache, None);
        assert!(matches!(
            waiters.park(scope, 0, None, None, t5),
            ParkOutcome::Parked { .. }
        ));
    }
}
