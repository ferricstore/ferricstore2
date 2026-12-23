//! Regression tests for both Wave 8 non-blocking follow-ups:
//! 1. Empty-park governed `Wake::Retry` peeks before spending, avoiding durable
//!    `Op::Spend` + `Op::Release` WAL churn when another partition of the same
//!    `flow_type` receives traffic.
//! 2. `CreditWaiters::released` immediately evicts the companion backup entry
//!    from `Router::waiters` via `Message::Remove(tag)` instead of leaving it
//!    live until the backup timer expires.

#[cfg(test)]
mod suite {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use wf_application::commands::flow::{self, FlowService, Term};
    use wf_application::commands::queue::{
        Cancellation, ClaimFlows, ClaimGovernance, ClaimedFlow, CreateFlows, NewFlow, Partition,
        QueueService, ServiceError,
    };

    use crate::supervision::waiters::{Arrival, ArrivalPartition, BucketMask, Waiters};

    use super::super::super::{QueueNode, QueueNodeConfig};
    use super::super::park::{CREDIT_WAIT_KEY_A, CREDIT_WAIT_KEY_B, credit_wait_key};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> TestResult<Self> {
            let suffix = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |since| since.as_nanos());
            let path = std::env::temp_dir().join(format!(
                "wf-w8-followup-{}-{nanos}-{suffix}-{tag}",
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
                .map(|(k, v)| (k.as_bytes().to_vec(), v))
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
        let cmd = flow::parse(name, &term_map(entries))?;
        Ok(call_sync(|reply| node.execute(cmd, reply))??)
    }

    fn set_strict_running_policy(node: &QueueNode, flow_type: &str, limit: i64) -> TestResult {
        let running = term_map(vec![(
            "running",
            term_map(vec![
                ("limit", Term::Int(limit)),
                ("enforcement", Term::text("strict_global")),
            ]),
        )]);
        let states = term_map(vec![(
            "queued",
            term_map(vec![("governance", term_map(vec![("limits", running)]))]),
        )]);
        let _ = run_flow(
            node,
            "FLOW.POLICY.SET",
            vec![("type", Term::text(flow_type)), ("states", states)],
        )?;
        Ok(())
    }

    fn create_in_part(
        node: &QueueNode,
        flow_type: &str,
        id: &str,
        partition: Option<&[u8]>,
    ) -> TestResult {
        call_sync(|reply| {
            node.create(
                CreateFlows {
                    flow_type: flow_type.as_bytes().to_vec(),
                    state: b"queued".to_vec(),
                    run_at_ms: None,
                    priority: 0,
                    flows: vec![NewFlow {
                        id: id.as_bytes().to_vec(),
                        partition: partition.map(<[u8]>::to_vec),
                        payload: None,
                    }],
                },
                reply,
            );
        })??;
        Ok(())
    }

    fn complete_flow(node: &QueueNode, flow: &ClaimedFlow) -> TestResult {
        let _ = run_flow(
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

    fn claim_for(
        flow_type: &str,
        worker: &str,
        partitions: Option<Vec<Vec<u8>>>,
        block_ms: Option<u64>,
        cancel: Option<Cancellation>,
    ) -> ClaimFlows {
        ClaimFlows {
            flow_type: flow_type.as_bytes().to_vec(),
            states: vec![b"queued".to_vec()],
            worker: worker.as_bytes().to_vec(),
            lease_ms: 30_000,
            limit: 1,
            priority: None,
            partitions,
            any_partition: false,
            prefer: None,
            reclaim: None,
            block_ms,
            cancellation: cancel,
            now_ms: None,
            records: None,
            governance: ClaimGovernance::default(),
        }
    }

    #[test]
    fn sentinel_keys_never_collide_with_any_flow_type_bucket() {
        assert_ne!(
            Waiters::bucket_for(CREDIT_WAIT_KEY_A),
            Waiters::bucket_for(CREDIT_WAIT_KEY_B)
        );
        for name in [
            b"jobs".as_slice(),
            b"orders",
            CREDIT_WAIT_KEY_A,
            CREDIT_WAIT_KEY_B,
        ] {
            assert_ne!(
                Waiters::bucket_for(name),
                Waiters::bucket_for(credit_wait_key(name))
            );
        }
    }

    /// Wave 8 follow-up #2: when `CreditWaiters::released` wakes a parked
    /// credit-exhausted claim, its companion backup timer in `Router::waiters`
    /// is evicted immediately in O(1) instead of lingering until the backup
    /// delay (2 s under `#[cfg(test)]`).
    #[test]
    fn credit_release_immediately_evicts_router_waiter_backup_entry() -> TestResult {
        let dir = TempDir::new("backup-evict")?;
        let node = open_node(&dir, 4)?;
        set_strict_running_policy(&node, "evict-q", 1)?;
        create_in_part(&node, "evict-q", "j1", None)?;
        create_in_part(&node, "evict-q", "j2", None)?;

        let first = call_sync(|reply| {
            QueueService::claim(&node, claim_for("evict-q", "w1", None, None, None), reply);
        })??;
        let held = first.first().ok_or("expected j1")?;

        let router = node.router.as_ref().ok_or("missing router")?;
        let (tx, rx) = mpsc::channel();
        QueueService::claim(
            &node,
            claim_for("evict-q", "w1", None, Some(0), Some(Cancellation::new())),
            Box::new(move |res| {
                let _sent = tx.send(res);
            }),
        );

        let wait_start = Instant::now();
        while (router.running.credit_waiters.len() == 0 || router.waiters.live_count() == 0)
            && wait_start.elapsed() < Duration::from_secs(2)
        {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(router.running.credit_waiters.len(), 1);
        assert_eq!(router.waiters.live_count(), 1);

        // Complete j1 -> durable release wakes the parked claim AND must evict
        // the 2 s companion backup entry from Router::waiters immediately!
        complete_flow(&node, held)?;
        let second = rx.recv_timeout(Duration::from_secs(2))??;
        assert_eq!(second.len(), 1);

        let evict_start = Instant::now();
        while router.waiters.live_count() > 0 && evict_start.elapsed() < Duration::from_millis(500)
        {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            router.waiters.live_count(),
            0,
            "companion backup entry should be evicted immediately on credit release, not linger for 2s"
        );
        Ok(())
    }

    /// Wave 8 follow-up #1: an empty-parked partition-restricted governed claim
    /// woken by a spurious/sibling arrival peeks before spending, creating zero
    /// limit owner/lease records until work arrives in its own partition.
    #[test]
    fn empty_parked_governed_claim_peeks_before_spending_on_sibling_traffic() -> TestResult {
        let dir = TempDir::new("empty-peek")?;
        let node = open_node(&dir, 4)?;
        set_strict_running_policy(&node, "part-q", 4)?;

        let router = node.router.as_ref().ok_or("missing router")?;
        let auto_target = Partition::Auto(1);
        let target_name = auto_target.name().to_vec();

        // Park a governed worker restricted strictly to auto bucket 1 while empty.
        let (tx, rx) = mpsc::channel();
        QueueService::claim(
            &node,
            claim_for(
                "part-q",
                "w-b1",
                Some(vec![target_name.clone()]),
                Some(0),
                Some(Cancellation::new()),
            ),
            Box::new(move |res| {
                let _sent = tx.send(res);
            }),
        );
        let park_start = Instant::now();
        while router.waiters.live_count() == 0 && park_start.elapsed() < Duration::from_secs(2) {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(router.waiters.live_count(), 1);

        // Snapshot the limit owner's `last_spend_at_ms` and log size AFTER the
        // initial park (the initial claim may have created the limit lease once).
        let limits_before = run_flow(&node, "FLOW.LIMIT.LIST", vec![])?;
        let log_bytes = |dir: &TempDir| -> TestResult<u64> {
            let mut total = 0_u64;
            for entry in std::fs::read_dir(dir.0.join("log"))? {
                let bytes = std::fs::read(entry?.path())?;
                let used = bytes.iter().rposition(|b| *b != 0).map_or(0, |i| i + 1);
                total = total.saturating_add(u64::try_from(used)?);
            }
            Ok(total)
        };
        let wal_before_spurious = log_bytes(&dir)?;

        // Trigger multiple conservative Wake::Retry wakeups for auto arrivals on
        // the same flow_type (as happens when another auto bucket gets traffic),
        // AND also insert a real Flow in a different auto bucket so `holders`
        // is non-empty and `empty::check` must run!
        let sibling = Partition::Auto(2);
        create_in_part(&node, "part-q", "other-bucket-1", Some(sibling.name()))?;
        std::thread::sleep(Duration::from_millis(20));
        let wal_after_sibling = log_bytes(&dir)?;
        for i in 0..5 {
            let mut mask = BucketMask::default();
            mask.insert(Waiters::bucket_for(b"part-q"));
            router.waiters.arrived_buckets(mask, |_| {
                vec![Arrival {
                    flow_type: b"part-q".to_vec(),
                    state: b"queued".to_vec(),
                    priority: 0,
                    partition: ArrivalPartition::Auto,
                    count: 1,
                    lost: false,
                }]
            });
            // Wait for the woken waiter to peek and re-park cleanly.
            let repark = Instant::now();
            while router.waiters.live_count() == 0 && repark.elapsed() < Duration::from_secs(1) {
                std::thread::sleep(Duration::from_millis(1));
            }
            assert_eq!(router.waiters.live_count(), 1, "iter {i}: expected re-park");
        }
        std::thread::sleep(Duration::from_millis(30));
        assert!(rx.try_recv().is_err());

        // Because every empty-park Retry peeked first (`empty::check`), ZERO
        // spend+release WAL writes occurred across the sibling create + 5 wakes!
        let limits_after = run_flow(&node, "FLOW.LIMIT.LIST", vec![])?;
        assert_eq!(
            limits_after, limits_before,
            "spurious empty-park retries must not spend/release credits on the limit owner"
        );
        let wal_after_retries = log_bytes(&dir)?;
        assert_eq!(
            wal_after_retries, wal_after_sibling,
            "expected zero WAL growth from empty-park retries (before_sibling={wal_before_spurious}, after_sibling={wal_after_sibling}, after_retries={wal_after_retries})"
        );

        // Now create a Flow in the worker's own partition -> wakes, peeks NonEmpty,
        // spends credit, and claims immediately!
        create_in_part(&node, "part-q", "match-1", Some(&target_name))?;
        let claimed = rx.recv_timeout(Duration::from_secs(2))??;
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].id, b"match-1");
        Ok(())
    }
}
