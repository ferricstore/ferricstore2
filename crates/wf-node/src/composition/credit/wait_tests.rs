//! End-to-end `QueueNode` tests for event-driven governed claim wakeups:
//! empty-queue parking on `router.waiters` and credit-exhausted parking on
//! `CreditWaiters` (Wave 8).

#[cfg(test)]
pub(super) mod suite {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use wf_application::commands::flow::{self, FlowService, Term};
    use wf_application::commands::queue::{
        Cancellation, ClaimFlows, ClaimGovernance, ClaimedFlow, CreateFlows, NewFlow, QueueService,
        ServiceError,
    };

    use super::super::super::{QueueNode, QueueNodeConfig};

    pub(in crate::composition::credit) type TestResult<T = ()> =
        Result<T, Box<dyn std::error::Error>>;

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    pub(in crate::composition::credit) struct TempDir(PathBuf);

    impl TempDir {
        pub(in crate::composition::credit) fn new(tag: &str) -> TestResult<Self> {
            let suffix = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |since| since.as_nanos());
            let path = std::env::temp_dir().join(format!(
                "wf-gov-wait-{}-{nanos}-{suffix}-{tag}",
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

    pub(in crate::composition::credit) fn open_node(
        dir: &TempDir,
        shards: u16,
    ) -> TestResult<QueueNode> {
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

    pub(in crate::composition::credit) fn call_sync<T: Send + 'static>(
        send: impl FnOnce(wf_application::commands::queue::Reply<T>),
    ) -> TestResult<Result<T, ServiceError>> {
        let (tx, rx) = mpsc::channel();
        send(Box::new(move |result| {
            let _sent = tx.send(result);
        }));
        Ok(rx.recv_timeout(Duration::from_secs(5))?)
    }

    pub(in crate::composition::credit) fn run_flow(
        node: &QueueNode,
        name: &str,
        entries: Vec<(&str, Term)>,
    ) -> TestResult<Term> {
        let command = flow::parse(name, &term_map(entries))?;
        Ok(call_sync(|reply| node.execute(command, reply))??)
    }

    pub(in crate::composition::credit) fn set_running_policy(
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

    pub(in crate::composition::credit) fn create_flows(
        node: &QueueNode,
        flow_type: &str,
        ids: &[&str],
    ) -> TestResult {
        let flows = ids
            .iter()
            .map(|id| NewFlow {
                id: id.as_bytes().to_vec(),
                partition: None,
                payload: None,
            })
            .collect();
        let created = call_sync(|reply| {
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
        assert_eq!(created.len(), ids.len());
        Ok(())
    }

    pub(in crate::composition::credit) fn complete_flow(
        node: &QueueNode,
        flow: &ClaimedFlow,
    ) -> TestResult {
        let _reply = run_flow(
            node,
            "FLOW.COMPLETE",
            vec![
                ("id", Term::Bin(flow.id.clone())),
                ("partition_key", Term::Bin(flow.partition.clone())),
                ("lease_token", Term::Bin(flow.lease_token.clone())),
                ("fencing_token", Term::Int(i64::try_from(flow.fence)?)),
            ],
        )?;
        Ok(())
    }

    pub(in crate::composition::credit) fn blocking_claim(
        flow_type: &str,
        worker: &str,
        limit: usize,
        block_ms: Option<u64>,
        cancellation: Option<Cancellation>,
    ) -> ClaimFlows {
        ClaimFlows {
            flow_type: flow_type.as_bytes().to_vec(),
            states: vec![b"queued".to_vec()],
            worker: worker.as_bytes().to_vec(),
            lease_ms: 30_000,
            limit,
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

    pub(in crate::composition::credit) fn credit_waiter_count(node: &QueueNode) -> usize {
        node.router
            .as_ref()
            .map_or(0, |router| router.running.credit_waiters.len())
    }

    fn woken_by_release_count(node: &QueueNode) -> u64 {
        node.router
            .as_ref()
            .map_or(0, |router| router.running.credit_waiters.woken_by_release())
    }

    #[test]
    fn idle_governed_blocking_claim_parks_wakes_on_arrival_and_cancels() -> TestResult {
        let dir = TempDir::new("idle-gov-wait")?;
        let node = open_node(&dir, 4)?;
        set_running_policy(&node, "empty-q", 1, false)?;

        // Park a blocking governed claim while the queue is completely empty.
        let cancel_live = Cancellation::new();
        let (tx, rx) = mpsc::channel();
        QueueService::claim(
            &node,
            blocking_claim("empty-q", "w-empty", 1, Some(0), Some(cancel_live)),
            Box::new(move |result| {
                let _sent = tx.send(result);
            }),
        );
        // Must stay parked (not return empty immediately) until work arrives.
        assert!(rx.recv_timeout(Duration::from_millis(40)).is_err());

        create_flows(&node, "empty-q", &["arrived-1"])?;
        let flows = rx.recv_timeout(Duration::from_secs(2))??;
        assert_eq!(flows.len(), 1);
        assert_eq!(
            flows.first().map(|f| f.id.as_slice()),
            Some(b"arrived-1".as_slice())
        );

        // Park a second blocking claim and cancel it (simulating disconnect).
        let cancel_disc = Cancellation::new();
        let (cx_tx, cx_rx) = mpsc::channel();
        QueueService::claim(
            &node,
            blocking_claim("empty-q", "w-cancel", 1, Some(0), Some(cancel_disc.clone())),
            Box::new(move |result| {
                let _sent = cx_tx.send(result);
            }),
        );
        assert!(cx_rx.recv_timeout(Duration::from_millis(30)).is_err());
        cancel_disc.cancel();
        let cancelled = cx_rx.recv_timeout(Duration::from_secs(2))??;
        assert_eq!(cancelled.len(), 0);

        // Finite block_ms on an empty governed queue expires cleanly.
        let finite = call_sync(|reply| {
            QueueService::claim(
                &node,
                blocking_claim("empty-q", "w-finite", 1, Some(40), None),
                reply,
            );
        })??;
        assert_eq!(finite.len(), 0);
        Ok(())
    }

    #[test]
    fn exhausted_governed_claim_wakes_immediately_on_durable_release() -> TestResult {
        let dir = TempDir::new("credit-wait-wake")?;
        let node = open_node(&dir, 4)?;
        set_running_policy(&node, "cap-q", 1, true)?;
        create_flows(&node, "cap-q", &["job-1", "job-2"])?;

        // Exhaust the running limit of 1 with worker "w-same".
        let first = call_sync(|reply| {
            QueueService::claim(
                &node,
                blocking_claim("cap-q", "w-same", 1, None, None),
                reply,
            );
        })??;
        let held = first.first().ok_or("expected first flow")?;

        // limit > 1 with block_ms = Some(0) MUST still refuse immediately so
        // push subscriptions halve their batch size down to 1.
        let multi = call_sync(|reply| {
            QueueService::claim(
                &node,
                blocking_claim("cap-q", "w-same", 2, Some(0), None),
                reply,
            );
        })?;
        assert!(matches!(multi, Err(ServiceError::Governance(_))));

        // limit == 1 with block_ms = Some(0) parks on CreditWaiters.
        let parked_at = Instant::now();
        let (tx, rx) = mpsc::channel();
        QueueService::claim(
            &node,
            blocking_claim("cap-q", "w-same", 1, Some(0), Some(Cancellation::new())),
            Box::new(move |result| {
                let _sent = tx.send(result);
            }),
        );
        while credit_waiter_count(&node) == 0 && parked_at.elapsed() < Duration::from_secs(2) {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(credit_waiter_count(&node), 1);
        assert!(rx.try_recv().is_err());

        // Complete Flow 1 -> durable Op::Release wakes the parked claim
        // directly through CreditWaiters (not the backup timer, 2 s in unit tests).
        let before_complete = Instant::now();
        complete_flow(&node, held)?;
        let complete_dur = before_complete.elapsed();
        let after_complete = Instant::now();
        let second = rx.recv_timeout(Duration::from_secs(2))??;
        let wake_after_complete = after_complete.elapsed();
        assert_eq!(second.len(), 1);
        assert!(
            woken_by_release_count(&node) >= 1,
            "expected CreditWaiters::released wake (parked_for={:?}, complete={complete_dur:?}, wake_after={wake_after_complete:?})",
            parked_at.elapsed()
        );
        assert!(
            wake_after_complete < Duration::from_secs(1),
            "expected wakeup well before the backup timer (complete={complete_dur:?}, wake_after={wake_after_complete:?})"
        );
        assert_eq!(credit_waiter_count(&node), 0);

        // Cancelling a parked credit-exhausted claim resolves cleanly with zero leak.
        create_flows(&node, "cap-q", &["job-3"])?;
        let cancel = Cancellation::new();
        let (cx_tx, cx_rx) = mpsc::channel();
        QueueService::claim(
            &node,
            blocking_claim("cap-q", "w-same", 1, Some(0), Some(cancel.clone())),
            Box::new(move |result| {
                let _sent = cx_tx.send(result);
            }),
        );
        assert!(cx_rx.recv_timeout(Duration::from_millis(30)).is_err());
        assert_eq!(credit_waiter_count(&node), 1);
        cancel.cancel();
        let cancelled = cx_rx.recv_timeout(Duration::from_secs(2))??;
        assert_eq!(cancelled.len(), 0);
        assert_eq!(credit_waiter_count(&node), 0);
        Ok(())
    }
}
