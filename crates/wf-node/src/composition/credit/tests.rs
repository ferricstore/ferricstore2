//! Concurrency and scheduling tests for governed Flow claims.

#[cfg(test)]
mod suite {
    use std::collections::HashSet;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use wf_application::commands::flow::{self, FlowService, Term};
    use wf_application::commands::queue::{
        ClaimFlows, ClaimedFlow, CreateFlows, NewFlow, QueueService, ServiceError,
    };

    use super::super::super::{QueueNode, QueueNodeConfig};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
    type ClaimBatch = Result<Vec<ClaimedFlow>, ServiceError>;

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> TestResult<Self> {
            let suffix = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |since| since.as_nanos());
            let path = std::env::temp_dir().join(format!(
                "wf-credit-test-{}-{nanos}-{suffix}-{tag}",
                std::process::id()
            ));
            std::fs::create_dir(&path)?;
            Ok(Self(path))
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _removed = std::fs::remove_dir_all(&self.0);
        }
    }

    struct ReleaseOnDrop(Option<mpsc::Sender<()>>);

    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _sent = tx.send(());
            }
        }
    }

    fn open_node(dir: &TempDir, shards: u16) -> TestResult<QueueNode> {
        let config = QueueNodeConfig {
            shards,
            schedule_poll: None,
            ..QueueNodeConfig::default()
        };
        Ok(QueueNode::open(&dir.0, config)?)
    }

    fn term_map(entries: Vec<(&str, Term)>) -> Term {
        Term::Map(
            entries
                .into_iter()
                .map(|(key, value)| (key.as_bytes().to_vec(), value))
                .collect(),
        )
    }

    fn call_sync<T: Send + 'static>(
        send: impl FnOnce(wf_application::commands::queue::Reply<T>),
    ) -> TestResult<Result<T, ServiceError>> {
        let (tx, rx) = mpsc::channel();
        send(Box::new(move |result| {
            let _sent = tx.send(result);
        }));
        Ok(rx.recv_timeout(Duration::from_secs(5))?)
    }

    fn run_flow(node: &QueueNode, name: &str, entries: Vec<(&str, Term)>) -> TestResult<Term> {
        let command = flow::parse(name, &term_map(entries))?;
        Ok(call_sync(|reply| node.execute(command, reply))??)
    }

    fn lease(node: &QueueNode, scope: &str, credits: i64) -> TestResult {
        let _reply = run_flow(
            node,
            "FLOW.LIMIT.LEASE",
            vec![
                ("scope", Term::text(scope)),
                ("shard_id", Term::Int(0)),
                ("amount", Term::Int(credits)),
                ("limit", Term::Int(credits)),
                ("ttl_ms", Term::Int(60_000)),
                ("now_ms", Term::Int(1_000)),
            ],
        )?;
        Ok(())
    }

    fn set_running_policy(
        node: &QueueNode,
        flow_type: &str,
        limit: i64,
        strict: bool,
    ) -> TestResult {
        let enforcement = if strict {
            "strict_global"
        } else {
            "approximate_global"
        };
        let running = term_map(vec![(
            "running",
            term_map(vec![
                ("limit", Term::Int(limit)),
                ("enforcement", Term::text(enforcement)),
            ]),
        )]);
        let policy = term_map(vec![(
            "queued",
            term_map(vec![("governance", term_map(vec![("limits", running)]))]),
        )]);
        let _reply = run_flow(
            node,
            "FLOW.POLICY.SET",
            vec![("type", Term::text(flow_type)), ("states", policy)],
        )?;
        Ok(())
    }

    fn create_many(node: &QueueNode, flow_type: &str, prefix: &str, count: usize) -> TestResult {
        let flows: Vec<NewFlow> = (0..count)
            .map(|index| NewFlow {
                id: format!("{prefix}-{index}").into_bytes(),
                partition: None,
                payload: None,
            })
            .collect();
        let created = call_sync(|reply| {
            node.create(
                CreateFlows {
                    flow_type: flow_type.as_bytes().to_vec(),
                    state: b"queued".to_vec(),
                    run_at_ms: Some(1_000),
                    priority: 0,
                    flows,
                },
                reply,
            );
        })??;
        assert_eq!(created.len(), count);
        Ok(())
    }

    fn claim_request(
        flow_type: &str,
        worker: &str,
        now: i64,
        scope: Option<&str>,
    ) -> TestResult<ClaimFlows> {
        let mut entries = vec![
            ("type", Term::text(flow_type)),
            ("state", Term::text("queued")),
            ("worker", Term::text(worker)),
            ("limit", Term::Int(1)),
            ("now_ms", Term::Int(now)),
        ];
        if let Some(scope) = scope {
            entries.extend([
                ("governance_limit_scope", Term::text(scope)),
                ("governance_shard_id", Term::Int(0)),
            ]);
        }
        Ok(flow::claim::parse("FLOW.CLAIM_DUE", &term_map(entries))?.request)
    }

    fn dispatch_claim(node: &QueueNode, req: ClaimFlows, tx: &mpsc::Sender<ClaimBatch>) {
        let tx = tx.clone();
        QueueService::claim(
            node,
            req,
            Box::new(move |result| {
                let _sent = tx.send(result);
            }),
        );
    }

    fn complete_flow(node: &QueueNode, flow: &ClaimedFlow, now: i64) -> TestResult {
        let _reply = run_flow(
            node,
            "FLOW.COMPLETE",
            vec![
                ("id", Term::Bin(flow.id.clone())),
                ("partition_key", Term::Bin(flow.partition.clone())),
                ("lease_token", Term::Bin(flow.lease_token.clone())),
                ("fencing_token", Term::Int(i64::try_from(flow.fence)?)),
                ("now_ms", Term::Int(now)),
            ],
        )?;
        Ok(())
    }

    #[test]
    fn governed_claims_do_not_block_or_wait_on_schedule_jobs() -> TestResult {
        let dir = TempDir::new("nonblocking-sched")?;
        let node = open_node(&dir, 4)?;
        let cached_count = 120_usize;
        let policy_count = 120_usize;
        let total = cached_count.saturating_add(policy_count);

        lease(&node, "scope-cached", i64::try_from(cached_count)?)?;
        set_running_policy(&node, "type-policy", i64::try_from(policy_count)?, true)?;
        create_many(&node, "type-cached", "c", cached_count)?;
        create_many(&node, "type-policy", "p", policy_count)?;

        // Hold the single schedule_jobs thread busy to prove governed claims do
        // not route through or serialize on it.
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let _release_guard = ReleaseOnDrop(Some(release_tx));
        let jobs = node
            .schedule_jobs
            .as_ref()
            .ok_or("schedule_jobs sender missing")?;
        jobs.send(Box::new(move || {
            let _sent = entered_tx.send(());
            let _released = release_rx.recv_timeout(Duration::from_secs(10));
        }))?;
        entered_rx.recv_timeout(Duration::from_secs(5))?;

        let (done_tx, done_rx) = mpsc::channel();
        for index in 0..cached_count {
            let req = claim_request(
                "type-cached",
                &format!("wc-{index}"),
                1_001,
                Some("scope-cached"),
            )?;
            dispatch_claim(&node, req, &done_tx);
        }
        for index in 0..policy_count {
            let req = claim_request("type-policy", &format!("wp-{index}"), 1_001, None)?;
            dispatch_claim(&node, req, &done_tx);
        }
        drop(done_tx);

        let mut seen = HashSet::with_capacity(total);
        let deadline = Instant::now()
            .checked_add(Duration::from_secs(5))
            .ok_or("clock overflow")?;
        for _ in 0..total {
            let wait = deadline.saturating_duration_since(Instant::now());
            let flows = done_rx.recv_timeout(wait)??;
            assert_eq!(flows.len(), 1);
            if let Some(flow) = flows.into_iter().next() {
                assert!(seen.insert(flow.id));
            }
        }
        assert_eq!(seen.len(), total);
        Ok(())
    }

    #[test]
    fn schedule_jobs_stays_responsive_during_governed_claim_burst() -> TestResult {
        let dir = TempDir::new("sched-responsive")?;
        let node = open_node(&dir, 4)?;
        let due_count = 220_usize;
        let extra_claims = 40_usize;
        let total_claims = due_count.saturating_add(extra_claims);

        lease(&node, "scope-burst", i64::try_from(due_count)?)?;
        create_many(&node, "type-burst", "b", due_count)?;

        let (done_tx, done_rx) = mpsc::channel();
        for index in 0..total_claims {
            let req = claim_request(
                "type-burst",
                &format!("wb-{index}"),
                1_001,
                Some("scope-burst"),
            )?;
            dispatch_claim(&node, req, &done_tx);
        }
        drop(done_tx);

        let (probe_tx, probe_rx) = mpsc::channel();
        let probe_sent = Instant::now();
        node.schedule_jobs
            .as_ref()
            .ok_or("schedule_jobs sender missing")?
            .send(Box::new(move || {
                let _sent = probe_tx.send(Instant::now());
            }))?;
        let probe_ran = probe_rx.recv_timeout(Duration::from_secs(2))?;
        assert!(
            probe_ran.saturating_duration_since(probe_sent) < Duration::from_secs(1),
            "schedule_jobs probe was stalled by governed claims"
        );

        let mut seen = HashSet::with_capacity(due_count);
        for _ in 0..total_claims {
            let flows = match done_rx.recv_timeout(Duration::from_secs(5))? {
                Ok(flows) => flows,
                Err(ServiceError::Governance(_)) => continue,
                Err(other) => return Err(format!("unexpected claim error: {other}").into()),
            };
            for flow in flows {
                assert!(seen.insert(flow.id));
            }
        }
        assert_eq!(seen.len(), due_count);
        Ok(())
    }

    #[test]
    fn concurrent_strict_policy_enforces_cap_and_empty_check() -> TestResult {
        let dir = TempDir::new("strict-cap")?;
        let node = open_node(&dir, 4)?;
        let cap = 5_usize;
        let total = 40_usize;

        set_running_policy(&node, "type-cap", i64::try_from(cap)?, true)?;
        create_many(&node, "type-cap", "k", total)?;

        let (done_tx, done_rx) = mpsc::channel();
        for _ in 0..total {
            dispatch_claim(
                &node,
                claim_request("type-cap", "wk", 1_001, None)?,
                &done_tx,
            );
        }
        drop(done_tx);

        let mut claimed = Vec::with_capacity(cap);
        let mut denied = 0_usize;
        for _ in 0..total {
            match done_rx.recv_timeout(Duration::from_secs(5))? {
                Ok(flows) => claimed.extend(flows),
                Err(ServiceError::Governance(_)) => denied = denied.saturating_add(1),
                Err(other) => return Err(format!("unexpected claim error: {other}").into()),
            }
        }
        assert_eq!(claimed.len(), cap);
        assert_eq!(denied, total.saturating_sub(cap));

        for flow in &claimed {
            complete_flow(&node, flow, 1_002)?;
        }
        std::thread::sleep(Duration::from_millis(50));
        let mut next_claimed = 0_usize;
        for _ in 0..cap {
            let req = claim_request("type-cap", "wk", 1_003, None)?;
            let batch = call_sync(|reply| QueueService::claim(&node, req, reply))??;
            next_claimed = next_claimed.saturating_add(batch.len());
        }
        assert_eq!(next_claimed, cap);

        lease(&node, "scope-empty", 1)?;
        let _spent = run_flow(
            &node,
            "FLOW.LIMIT.SPEND",
            vec![
                ("scope", Term::text("scope-empty")),
                ("shard_id", Term::Int(0)),
                ("amount", Term::Int(1)),
                ("now_ms", Term::Int(1_001)),
            ],
        )?;
        let (empty_tx, empty_rx) = mpsc::channel();
        for index in 0..20_usize {
            let req = claim_request(
                "type-none",
                &format!("we-{index}"),
                1_002,
                Some("scope-empty"),
            )?;
            dispatch_claim(&node, req, &empty_tx);
        }
        drop(empty_tx);
        for _ in 0..20_usize {
            let flows = empty_rx.recv_timeout(Duration::from_secs(5))??;
            assert_eq!(flows.len(), 0);
        }
        Ok(())
    }
}
