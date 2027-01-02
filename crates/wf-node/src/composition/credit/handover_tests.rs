//! A policy's running limit across workers: a credit one gives back serves
//! whichever claims next (ADR-014 step 15d, amended).

#[cfg(test)]
mod suite {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use wf_application::commands::flow::Term;
    use wf_application::commands::queue::{ClaimedFlow, QueueService};

    use super::super::super::QueueNode;
    use super::super::park::is_credit_exhausted;
    use super::super::wait_tests::suite::{
        TempDir, TestResult, blocking_claim, call_sync, complete_flow, create_flows,
        credit_waiter_count, open_node, run_flow, set_running_policy,
    };

    /// Claims 4 per worker at once and counts the Flows taken; only the limit may refuse.
    fn claim_burst(node: &QueueNode, workers: &[String]) -> TestResult<usize> {
        let (tx, rx) = mpsc::channel();
        for worker in workers {
            let reply_tx = tx.clone();
            QueueService::claim(
                node,
                blocking_claim("fair-q", worker, 4, None, None),
                Box::new(move |result| {
                    let _sent = reply_tx.send(result);
                }),
            );
        }
        drop(tx);
        let mut claimed = 0_usize;
        for _ in workers {
            match rx.recv_timeout(Duration::from_secs(5))? {
                Ok(flows) => claimed = claimed.saturating_add(flows.len()),
                Err(error) if is_credit_exhausted(&error) => {}
                Err(error) => return Err(format!("unexpected claim error {error:?}").into()),
            }
        }
        Ok(claimed)
    }

    /// Every credit of the type's running limit: free, idle and in use.
    fn running_credits(node: &QueueNode) -> TestResult<(i64, i64, i64)> {
        let Term::List(owners) = run_flow(node, "FLOW.LIMIT.LIST", vec![])? else {
            return Err("expected a list of limits".into());
        };
        let owner = owners.first().ok_or("the running limit is not listed")?;
        let int = |term: &Term, key: &str| match term.get(key.as_bytes()) {
            Some(Term::Int(value)) => *value,
            _ => 0,
        };
        let Some(Term::Map(leases)) = owner.get(b"leases") else {
            return Err("missing leases map".into());
        };
        let sum = |key: &str| leases.iter().map(|(_, lease)| int(lease, key)).sum();
        Ok((int(owner, "free"), sum("available"), sum("in_use")))
    }

    #[test]
    fn a_cold_herd_takes_the_whole_limit_and_never_more() -> TestResult {
        for strict in [true, false] {
            let dir = TempDir::new("cold-herd")?;
            let node = open_node(&dir, 8)?;
            set_running_policy(&node, "fair-q", 48, strict)?;
            let ids: Vec<String> = (0..120).map(|i| format!("fair-{i}")).collect();
            let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();
            create_flows(&node, "fair-q", &id_refs)?;
            let herd: Vec<String> = (0..96).map(|i| format!("fw-{i}")).collect();
            assert_eq!(claim_burst(&node, &herd)?, 48, "strict {strict}");
            assert_eq!(running_credits(&node)?, (0, 0, 48), "strict {strict}");
            assert_eq!(claim_burst(&node, &herd)?, 0, "strict {strict}");
        }
        Ok(())
    }

    /// Claims one Flow, asking again while the limit refuses: a credit comes
    /// back once its release is durable, a moment after the completion's answer.
    fn claim_soon(node: &QueueNode, flow_type: &str, worker: &str) -> TestResult<ClaimedFlow> {
        let until = Instant::now() + Duration::from_secs(3);
        loop {
            let claim = blocking_claim(flow_type, worker, 1, None, None);
            match call_sync(|reply| QueueService::claim(node, claim, reply))? {
                Ok(flows) => return flows.into_iter().next().ok_or("no Flow is left".into()),
                Err(error) if Instant::now() >= until => {
                    return Err(format!("{worker} never got the free credit: {error:?}").into());
                }
                Err(_) => std::thread::sleep(Duration::from_millis(2)),
            }
        }
    }

    #[test]
    fn a_finished_flow_makes_room_for_any_worker() -> TestResult {
        // The claims' leases last 30 s: a credit that stayed with the worker
        // that gave it back would keep the others out for as long.
        for strict in [true, false] {
            let dir = TempDir::new("handover")?;
            let node = open_node(&dir, 8)?;
            set_running_policy(&node, "hand-q", 1, strict)?;
            let ids: Vec<String> = (0..24).map(|i| format!("hand-{i}")).collect();
            let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();
            create_flows(&node, "hand-q", &id_refs)?;
            for turn in 0..24 {
                let flow = claim_soon(&node, "hand-q", &format!("worker-{turn}"))?;
                complete_flow(&node, &flow)?;
            }
        }
        Ok(())
    }

    /// The leases to try: on a slow machine one may end before it is extended,
    /// and the next one is longer.
    const LEASES: [u64; 3] = [200, 1_000, 5_000];

    #[test]
    fn credits_kept_ahead_come_back_though_a_long_flow_runs_on() -> TestResult {
        for lease_ms in LEASES {
            if credits_come_back(lease_ms)? {
                return Ok(());
            }
        }
        Err("every lease ended before it was extended".into())
    }

    /// An approximate limit's first claim spends the whole limit ahead for a
    /// lease of `lease_ms`. The Flow it took then runs on for long, so the
    /// limit's lease lasts, and the credits kept ahead must not be lost with
    /// it. Whether the Flow's lease was extended before it ended.
    fn credits_come_back(lease_ms: u64) -> TestResult<bool> {
        let dir = TempDir::new("kept-ahead")?;
        let node = open_node(&dir, 4)?;
        set_running_policy(&node, "long-q", 4, false)?;
        create_flows(&node, "long-q", &["long", "short-1", "short-2", "short-3"])?;
        let mut claim = blocking_claim("long-q", "w-long", 1, None, None);
        claim.lease_ms = lease_ms;
        let taken = Instant::now();
        let flows = call_sync(|reply| QueueService::claim(&node, claim, reply))??;
        let long = flows.first().ok_or("the first claim took nothing")?;
        let extend = vec![
            ("id", Term::Bin(long.id.clone())),
            ("partition_key", Term::Bin(long.partition.clone())),
            ("lease_token", Term::Bin(long.lease_token.clone())),
            ("fencing_token", Term::Int(i64::try_from(long.fence)?)),
            ("lease_ms", Term::Int(60_000)),
        ];
        let extended = run_flow(&node, "FLOW.EXTEND_LEASE", extend);
        // A lease is counted in whole milliseconds, the first one begun.
        if extended.is_err() && taken.elapsed() >= Duration::from_millis(lease_ms - 1) {
            return Ok(false);
        }
        extended?;
        std::thread::sleep(Duration::from_millis(lease_ms + 50));
        for turn in 0..3 {
            let flow = claim_soon(&node, "long-q", &format!("w-short-{turn}"))?;
            assert_ne!(flow.id, long.id);
        }
        Ok(true)
    }

    #[test]
    fn waiting_workers_take_a_running_limits_credits_in_the_order_they_came() -> TestResult {
        let dir = TempDir::new("handover-wait")?;
        let node = open_node(&dir, 8)?;
        set_running_policy(&node, "turn-q", 1, true)?;
        let ids: Vec<String> = (0..9).map(|i| format!("turn-{i}")).collect();
        let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        create_flows(&node, "turn-q", &id_refs)?;
        let mut held = claim_soon(&node, "turn-q", "first")?;
        let (tx, rx) = mpsc::channel();
        for turn in 0..8_usize {
            let reply = tx.clone();
            QueueService::claim(
                &node,
                blocking_claim("turn-q", &format!("waits-{turn}"), 1, Some(0), None),
                Box::new(move |result| {
                    let _sent = reply.send((turn, result));
                }),
            );
            let until = Instant::now() + Duration::from_secs(3);
            while credit_waiter_count(&node) <= turn {
                assert!(Instant::now() < until, "waits-{turn} never began to wait");
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        for expected in 0..8_usize {
            complete_flow(&node, &held)?;
            let (turn, result) = rx.recv_timeout(Duration::from_secs(3))?;
            assert_eq!(turn, expected);
            held = result?.into_iter().next().ok_or("woken without a Flow")?;
        }
        Ok(())
    }
}
