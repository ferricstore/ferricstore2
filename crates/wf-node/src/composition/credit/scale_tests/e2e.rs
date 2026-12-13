//! End-to-end single-probe, strict-FIFO, and policy-removal tests on a live
//! `QueueNode` (Wave 11F).

#[cfg(test)]
mod suite {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use wf_application::commands::flow::{self, FlowService, Term};
    use wf_application::commands::queue::{
        Cancellation, ClaimedFlow, CreateFlows, NewFlow, QueueService, ServiceError,
    };

    use super::super::super::super::{QueueNode, QueueNodeConfig};
    use super::super::{TestResult, claim_req, policy_states, term_map};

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
                "wf-gov-scale-{}-{nanos}-{suffix}-{tag}",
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

    fn call_sync<T: Send + 'static>(
        send: impl FnOnce(wf_application::commands::queue::Reply<T>),
    ) -> TestResult<Result<T, ServiceError>> {
        let (tx, rx) = mpsc::channel();
        send(Box::new(move |res| {
            let _sent = tx.send(res);
        }));
        Ok(rx.recv_timeout(Duration::from_secs(5))?)
    }

    fn run_flow(node: &QueueNode, name: &str, entries: Vec<(&str, Term)>) -> TestResult<Term> {
        let cmd = flow::parse(name, &term_map(entries))?;
        Ok(call_sync(|reply| node.execute(cmd, reply))??)
    }

    fn create_jobs(node: &QueueNode, flow_type: &str, count: usize) -> TestResult {
        let flows = (0..count)
            .map(|i| NewFlow {
                id: format!("job-{i}").into_bytes(),
                partition: None,
                payload: None,
            })
            .collect();
        let _created = call_sync(|reply| {
            node.create(
                CreateFlows {
                    flow_type: flow_type.as_bytes().to_vec(),
                    state: b"queued".to_vec(),
                    run_at_ms: None,
                    priority: 0,
                    flows,
                },
                reply,
            );
        })??;
        Ok(())
    }

    #[test]
    fn queued_waiters_use_single_probe_drain_fairly_and_wake_on_policy_removal() -> TestResult {
        let dir = TempDir::new("single-probe-e2e")?;
        let node = QueueNode::open(
            &dir.0,
            QueueNodeConfig {
                shards: 4,
                schedule_poll: None,
                ..QueueNodeConfig::default()
            },
        )?;
        let _ = run_flow(
            &node,
            "FLOW.POLICY.SET",
            vec![
                ("type", Term::text("fair-e2e")),
                ("states", policy_states(Some(1))),
            ],
        )?;
        create_jobs(&node, "fair-e2e", 30)?;

        let initial = call_sync(|reply| {
            QueueService::claim(&node, claim_req("fair-e2e", "w-same", None, None), reply);
        })??;
        let mut current = initial.into_iter().next().ok_or("expected first job")?;

        let router = node.router.as_ref().ok_or("missing router")?;
        let mut rxs: Vec<mpsc::Receiver<ClaimBatch>> = Vec::with_capacity(16);
        let (first_tx, first_rx) = mpsc::channel();
        QueueService::claim(
            &node,
            claim_req("fair-e2e", "w-same", Some(0), Some(Cancellation::new())),
            Box::new(move |res| {
                let _sent = first_tx.send(res);
            }),
        );
        rxs.push(first_rx);
        let start = Instant::now();
        while router.running.credit_waiters.len() < 1 && start.elapsed() < Duration::from_secs(2) {
            std::thread::sleep(Duration::from_millis(1));
        }
        for _ in 1..16 {
            let (tx, rx) = mpsc::channel();
            QueueService::claim(
                &node,
                claim_req("fair-e2e", "w-same", Some(0), Some(Cancellation::new())),
                Box::new(move |res| {
                    let _sent = tx.send(res);
                }),
            );
            rxs.push(rx);
        }
        assert_eq!(router.running.credit_waiters.len(), 16);
        assert_eq!(router.running.credit_waiters.armed_timer_count(), 1);

        for rx in rxs.drain(..10) {
            let _ = run_flow(
                &node,
                "FLOW.COMPLETE",
                vec![
                    ("id", Term::Bin(current.id.clone())),
                    ("partition_key", Term::Bin(current.partition.clone())),
                    ("lease_token", Term::Bin(current.lease_token.clone())),
                    ("fencing_token", Term::Int(i64::try_from(current.fence)?)),
                ],
            )?;
            current = rx
                .recv_timeout(Duration::from_secs(2))??
                .into_iter()
                .next()
                .ok_or("expected claimed job")?;
        }
        assert_eq!(router.running.credit_waiters.len(), 6);
        assert_eq!(router.running.credit_waiters.armed_timer_count(), 1);

        let before_remove = Instant::now();
        let _ = run_flow(
            &node,
            "FLOW.POLICY.SET",
            vec![
                ("type", Term::text("fair-e2e")),
                ("states", policy_states(None)),
                ("replace", Term::Bool(true)),
            ],
        )?;
        for rx in rxs {
            let claimed = rx.recv_timeout(Duration::from_secs(1))??;
            assert_eq!(claimed.len(), 1);
        }
        assert!(before_remove.elapsed() < Duration::from_secs(1));
        assert_eq!(router.running.credit_waiters.len(), 0);
        Ok(())
    }
}
