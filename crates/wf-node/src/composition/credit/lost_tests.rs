//! The places of Flows whose workers are gone, and of those that still run, in
//! limits spent from directly or through the cache.

#[cfg(test)]
mod suite {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use wf_application::commands::flow::Term;
    use wf_application::commands::queue::{Cancellation, QueueService, ServiceError};

    use super::super::wait_tests::suite::{
        TempDir, TestResult, blocking_claim, call_sync, create_flows, credit_waiter_count,
        open_node, run_flow, set_running_policy,
    };

    fn a_waiting_claim_gets_the_place_of_a_lost_flow(strict: bool) -> TestResult {
        let dir = TempDir::new(if strict {
            "lost-strict"
        } else {
            "lost-approximate"
        })?;
        let node = open_node(&dir, 4)?;
        set_running_policy(&node, "lost", 2, strict)?;
        create_flows(&node, "lost", &["job-1", "job-2", "job-3"])?;
        // One worker is gone, and one has a long job, which keeps the limit's
        // lease from ending with the first one's.
        for (worker, lease_ms) in [("w-gone", 400), ("w-long", 30_000)] {
            let mut claim = blocking_claim("lost", worker, 1, None, None);
            claim.lease_ms = lease_ms;
            let claimed = call_sync(|reply| node.claim(claim, reply))??;
            assert_eq!(claimed.len(), 1, "{worker}, strict {strict}");
        }

        let asked = Instant::now();
        let (sender, receiver) = mpsc::channel();
        let waits = blocking_claim("lost", "w-waits", 1, Some(0), Some(Cancellation::new()));
        node.claim(
            waits,
            Box::new(move |claimed| {
                let _sent = sender.send(claimed);
            }),
        );
        while credit_waiter_count(&node) == 0 && asked.elapsed() < Duration::from_secs(2) {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(credit_waiter_count(&node), 1, "strict {strict}");
        // Nobody completes the first. The waiting claim looks again after two
        // seconds in unit tests, and the lease has ended by then.
        let claimed = receiver.recv_timeout(Duration::from_secs(5))??;
        assert_eq!(claimed.len(), 1, "strict {strict}");
        Ok(())
    }

    #[test]
    fn a_claim_that_waits_on_a_strict_limit_gets_the_place_of_a_lost_flow() -> TestResult {
        a_waiting_claim_gets_the_place_of_a_lost_flow(true)
    }

    #[test]
    fn a_claim_that_waits_on_an_approximate_limit_gets_the_place_of_a_lost_flow() -> TestResult {
        a_waiting_claim_gets_the_place_of_a_lost_flow(false)
    }

    /// Places set aside for later claims are taken without asking the limit, whose
    /// lease must last as long as the Flows claimed on them.
    #[test]
    fn a_flow_on_a_place_set_aside_is_counted_until_its_lease_ends() -> TestResult {
        let dir = TempDir::new("set-aside")?;
        let node = open_node(&dir, 4)?;
        set_running_policy(&node, "aside", 4, false)?;
        for id in ["1", "2", "3", "4", "5", "6", "7"] {
            let create = vec![
                ("id", Term::text(id)),
                ("type", Term::text("aside")),
                ("now_ms", Term::Int(500)),
            ];
            run_flow(&node, "FLOW.CREATE", create)?;
        }
        let claim = |now: u64| -> TestResult<Result<usize, ServiceError>> {
            let mut claim = blocking_claim("aside", "w", 1, None, None);
            (claim.now_ms, claim.lease_ms) = (Some(now), 1_000);
            let claimed = call_sync(|reply| node.claim(claim, reply))?;
            Ok(claimed.map(|flows| flows.len()))
        };
        // The first claim spends all four places, and leaves three for later.
        assert_eq!(claim(1_000)?, Ok(1));
        assert_eq!(claim(1_900)?, Ok(1));
        // The first one's lease ended at 2000. The second runs until 2900, so
        // there is room for three.
        for _ in 0..3 {
            assert_eq!(claim(2_100)?, Ok(1));
        }
        assert!(claim(2_100)?.is_err(), "a fifth runs under a limit of four");
        // At 2900 the second one's lease has ended, too.
        assert_eq!(claim(2_950)?, Ok(1));
        assert!(claim(2_950)?.is_err());
        Ok(())
    }
}
