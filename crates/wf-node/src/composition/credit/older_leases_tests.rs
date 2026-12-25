//! Places a node on 0.2.13 leased to single workers. Here all workers share
//! one lease, so what is unused in the others has to come to it.

#[cfg(test)]
mod suite {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use crate::composition::QueueNode;
    use wf_application::commands::flow::Term;
    use wf_application::commands::flow::effect::Credit;
    use wf_application::commands::flow::governance::policy::running_scope;
    use wf_application::commands::queue::{Cancellation, QueueService, ServiceError};

    use super::super::release_all;
    use super::super::wait_tests::suite::{
        TempDir, TestResult, blocking_claim, call_sync, create_flows, credit_waiter_count,
        open_node, run_flow, set_running_policy,
    };

    const TYPE: &str = "older";

    /// Leases all of the limit's four places to worker lease 2, for long, and
    /// spends one: a Flow that runs on. The rest is unused.
    fn older_lease(node: &QueueNode) -> TestResult<Vec<u8>> {
        let scope = || Term::Bin(running_scope(TYPE.as_bytes()));
        let lease = vec![
            ("scope", scope()),
            ("shard_id", Term::Int(2)),
            ("amount", Term::Int(4)),
            ("limit", Term::Int(4)),
            ("ttl_ms", Term::Int(900_000)),
        ];
        run_flow(node, "FLOW.LIMIT.LEASE", lease)?;
        let one = vec![
            ("scope", scope()),
            ("shard_id", Term::Int(2)),
            ("amount", Term::Int(1)),
        ];
        let reply = run_flow(node, "FLOW.LIMIT.SPEND", one)?;
        match reply.get(b"reservation_ids") {
            Some(Term::List(ids)) => match ids.first() {
                Some(Term::Bin(id)) => Ok(id.clone()),
                other => Err(format!("a reservation expected: {other:?}").into()),
            },
            other => Err(format!("reservations expected: {other:?}").into()),
        }
    }

    fn claim(node: &QueueNode, worker: &str) -> TestResult<Result<usize, ServiceError>> {
        let claim = blocking_claim(TYPE, worker, 1, None, None);
        Ok(call_sync(|reply| node.claim(claim, reply))?.map(|flows| flows.len()))
    }

    fn unused_places_of_older_leases_serve_every_worker(strict: bool) -> TestResult {
        let dir = TempDir::new(if strict {
            "older-strict"
        } else {
            "older-approximate"
        })?;
        let node = open_node(&dir, 4)?;
        set_running_policy(&node, TYPE, 4, strict)?;
        create_flows(&node, TYPE, &["f1", "f2", "f3", "f4", "f5"])?;
        let runs_on = older_lease(&node)?;
        for worker in ["w1", "w2", "w3"] {
            assert_eq!(claim(&node, worker)?, Ok(1), "{worker}, strict {strict}");
        }
        // With the one that runs on, four run: the limit holds.
        assert!(claim(&node, "w4")?.is_err(), "strict {strict}");

        // A claim that waits has the last place once that one is done, at once.
        let asked = Instant::now();
        let (sender, receiver) = mpsc::channel();
        let waits = blocking_claim(TYPE, "w5", 1, Some(0), Some(Cancellation::new()));
        node.claim(
            waits,
            Box::new(move |claimed| {
                let _sent = sender.send(claimed);
            }),
        );
        while credit_waiter_count(&node) == 0 && asked.elapsed() < Duration::from_secs(2) {
            std::thread::sleep(Duration::from_millis(1));
        }
        let router = node.router.as_ref().ok_or("a running node expected")?;
        let woken = router.running.credit_waiters.woken_by_release();
        let credit = Credit {
            scope: running_scope(TYPE.as_bytes()),
            shard_id: 2,
            reservation_id: runs_on,
        };
        release_all(router, vec![credit]);
        let claimed = receiver.recv_timeout(Duration::from_secs(5))??;
        assert_eq!(claimed.len(), 1, "strict {strict}");
        // Not by the look a waiting claim takes from time to time.
        assert!(router.running.credit_waiters.woken_by_release() > woken);
        assert!(claim(&node, "w6")?.is_err(), "strict {strict}");
        Ok(())
    }

    #[test]
    fn unused_places_of_older_leases_serve_every_worker_of_a_strict_limit() -> TestResult {
        unused_places_of_older_leases_serve_every_worker(true)
    }

    #[test]
    fn unused_places_of_older_leases_serve_every_worker_of_an_approximate_limit() -> TestResult {
        unused_places_of_older_leases_serve_every_worker(false)
    }
}
