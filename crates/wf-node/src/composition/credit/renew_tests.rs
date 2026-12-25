//! The place of a Flow whose lease is extended, or whose extension is refused:
//! a running limit counts each Flow that a worker still has.

#[cfg(test)]
mod suite {
    use wf_application::commands::flow::Term;
    use wf_application::commands::queue::{ClaimedFlow, QueueService, ServiceError};

    use super::super::super::QueueNode;
    use super::super::wait_tests::suite::{
        TempDir, TestResult, blocking_claim, call_sync, open_node, run_flow, set_running_policy,
    };

    /// A node of one shard with the due Flows `job-1` to `job-3` of type `jobs`,
    /// of which one may run at a time.
    fn one_at_a_time(dir: &TempDir) -> TestResult<QueueNode> {
        let node = open_node(dir, 1)?;
        set_running_policy(&node, "jobs", 1, false)?;
        for id in ["job-1", "job-2", "job-3"] {
            let create = vec![
                ("id", Term::text(id)),
                ("type", Term::text("jobs")),
                ("now_ms", Term::Int(500)),
            ];
            run_flow(&node, "FLOW.CREATE", create)?;
        }
        Ok(node)
    }

    /// Claims a Flow at `now` for 1000 ms.
    fn claim(node: &QueueNode, now: u64) -> TestResult<Result<ClaimedFlow, ServiceError>> {
        let mut claim = blocking_claim("jobs", "w", 1, None, None);
        (claim.now_ms, claim.lease_ms) = (Some(now), 1_000);
        let claimed = call_sync(|reply| node.claim(claim, reply))?;
        claimed
            .map(|flows| flows.into_iter().next().ok_or("nothing claimed"))
            .map_or_else(|error| Ok(Err(error)), |flow| Ok(Ok(flow?)))
    }

    /// Sends `name` for `flow` at `now`, to hold it for 1000 ms more.
    fn hold(
        node: &QueueNode,
        name: &str,
        (flow, now): (&ClaimedFlow, i64),
        more: Vec<(&str, Term)>,
    ) -> TestResult<Term> {
        let mut fields = vec![
            ("id", Term::Bin(flow.id.clone())),
            ("partition_key", Term::Bin(flow.partition.clone())),
            ("lease_token", Term::Bin(flow.lease_token.clone())),
            ("fencing_token", Term::Int(i64::try_from(flow.fence)?)),
            ("lease_ms", Term::Int(1_000)),
            ("now_ms", Term::Int(now)),
        ];
        fields.extend(more);
        run_flow(node, name, fields)
    }

    /// A worker whose clock is ahead believes that its lease ended. That its step
    /// is refused does not take the Flow from it.
    #[test]
    fn a_refused_step_leaves_its_flow_the_place_it_has() -> TestResult {
        let dir = TempDir::new("refused-step")?;
        let node = one_at_a_time(&dir)?;
        let first = claim(&node, 1_000)??;
        let elsewhere = vec![
            ("from_state", Term::text("elsewhere")),
            ("to_state", Term::text("next")),
        ];
        let refused = hold(&node, "FLOW.STEP_CONTINUE", (&first, 2_500), elsewhere);
        assert!(refused.is_err(), "{refused:?}");
        assert!(
            claim(&node, 1_100)?.is_err(),
            "two run under a limit of one"
        );
        // Its worker still has it.
        hold(&node, "FLOW.EXTEND_LEASE", (&first, 1_200), vec![])?;
        Ok(())
    }

    /// A worker whose clock is behind does not know that its lease ended, and
    /// that another Flow got its place.
    #[test]
    fn an_extension_by_a_clock_behind_needs_a_place_too() -> TestResult {
        let dir = TempDir::new("clock-behind")?;
        let node = one_at_a_time(&dir)?;
        let first = claim(&node, 1_000)??;
        let _second = claim(&node, 2_100)??;
        let extended = hold(&node, "FLOW.EXTEND_LEASE", (&first, 1_900), vec![]);
        assert!(extended.is_err(), "two run under a limit of one");
        Ok(())
    }
}
