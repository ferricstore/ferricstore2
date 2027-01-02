//! Tests for the zero-alloc `Router::single_owner_shard` and single-shard
//! `FLOW.CLAIM_DUE` fast paths (both packed and unpacked, blocking, mixed
//! priorities, short spillover, and governed credit conservation).

#[cfg(test)]
mod suite {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    use wf_application::commands::flow::{self, FlowService, Term};
    use wf_application::commands::queue::{
        Cancellation, ClaimFlows, ClaimGovernance, CreateFlows, NewFlow, Partition, QueueService,
        ServiceError,
    };

    use super::super::super::{QueueNode, QueueNodeConfig};
    use super::super::round::ShardSet;
    use super::super::{Blocking, ClaimPlan, ClaimRun, attempt, start_packed_routed};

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
                "wf-single-claim-{}-{nanos}-{suffix}-{tag}",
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

    fn create_one(
        node: &QueueNode,
        flow_type: &str,
        id: &str,
        partition: Option<&[u8]>,
        priority: u8,
    ) -> TestResult {
        let _created = call_sync(|reply| {
            node.create(
                CreateFlows {
                    flow_type: flow_type.as_bytes().to_vec(),
                    state: b"queued".to_vec(),
                    run_at_ms: None,
                    priority,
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

    fn claim_req(
        flow_type: &str,
        partitions: Option<Vec<Vec<u8>>>,
        limit: usize,
        block_ms: Option<u64>,
    ) -> ClaimFlows {
        ClaimFlows {
            flow_type: flow_type.as_bytes().to_vec(),
            states: vec![b"queued".to_vec()],
            worker: b"w1".to_vec(),
            lease_ms: 30_000,
            limit,
            priority: None,
            partitions,
            any_partition: false,
            prefer: None,
            reclaim: None,
            block_ms,
            cancellation: block_ms.map(|_| Cancellation::new()),
            now_ms: None,
            records: None,
            governance: ClaimGovernance::default(),
        }
    }

    #[test]
    fn single_owner_shard_matches_single_partition_and_unfiltered_single_holder() -> TestResult {
        let dir = TempDir::new("owner")?;
        let node = QueueNode::open(
            &dir.0,
            QueueNodeConfig {
                shards: 8,
                schedule_poll: None,
                ..QueueNodeConfig::default()
            },
        )?;
        let router = node.router.as_ref().ok_or("missing router")?;

        let p_only = [Partition::Named(b"tenant-a".to_vec())];
        let expected_shard = router.route(p_only.first().ok_or("missing partition")?);
        let req = claim_req("jobs", Some(vec![b"tenant-a".to_vec()]), 4, None);
        assert_eq!(
            router.single_owner_shard(&req, Some(&p_only)),
            Some(expected_shard)
        );

        // Empty unfiltered queue has no single owner and no holder shard.
        let unfiltered = claim_req("jobs", None, 4, None);
        assert_eq!(router.single_owner_shard(&unfiltered, None), None);
        assert!(!router.has_holder_shard(&unfiltered, None));

        // Create work on one partition -> unfiltered finds exactly that 1 shard!
        create_one(&node, "jobs", "j1", Some(b"tenant-a"), 1)?;
        create_one(&node, "jobs", "j2", Some(b"tenant-a"), 9)?;
        assert_eq!(
            router.single_owner_shard(&unfiltered, None),
            Some(expected_shard)
        );
        assert!(router.has_holder_shard(&unfiltered, None));

        // Mixed priorities on that single shard still return highest priority first
        // on the packed fast path!
        let packed = call_sync(|reply| {
            QueueService::claim_due_packed(
                &node,
                claim_req("jobs", Some(vec![b"tenant-a".to_vec()]), 1, None),
                reply,
            );
        })??;
        assert_eq!(packed.len(), 1);
        let first = packed.items.first().ok_or("missing first")?;
        assert_eq!(first.id.slice(&packed.data), b"j2");

        // Second claim takes remaining lower-priority Flow, then empty returns 0.
        let second = call_sync(|reply| {
            QueueService::claim(
                &node,
                claim_req("jobs", Some(vec![b"tenant-a".to_vec()]), 4, None),
                reply,
            );
        })??;
        assert_eq!(second.len(), 1);
        assert_eq!(
            second.first().map(|f| f.id.as_slice()),
            Some(b"j1".as_slice())
        );
        let empty = call_sync(|reply| {
            QueueService::claim_due_packed(
                &node,
                claim_req("jobs", Some(vec![b"tenant-a".to_vec()]), 4, None),
                reply,
            );
        })??;
        assert!(empty.is_empty());
        Ok(())
    }

    #[test]
    fn blocking_single_partition_fast_path_parks_and_wakes_on_arrival() -> TestResult {
        let dir = TempDir::new("block")?;
        let node = QueueNode::open(
            &dir.0,
            QueueNodeConfig {
                shards: 4,
                schedule_poll: None,
                ..QueueNodeConfig::default()
            },
        )?;
        let (tx, rx) = mpsc::channel();
        QueueService::claim_due_packed(
            &node,
            claim_req("park-q", Some(vec![b"p1".to_vec()]), 2, Some(5_000)),
            Box::new(move |res| {
                let _sent = tx.send(res);
            }),
        );
        assert!(rx.recv_timeout(Duration::from_millis(30)).is_err());

        create_one(&node, "park-q", "arrived", Some(b"p1"), 0)?;
        let claimed = rx.recv_timeout(Duration::from_secs(2))??;
        assert_eq!(claimed.len(), 1);
        assert_eq!(
            claimed.items.first().map(|i| i.id.slice(&claimed.data)),
            Some(b"arrived".as_slice())
        );
        Ok(())
    }

    /// A claim asks which shards have work before it reads how often work
    /// came. What came between the two is in neither: nobody would wake it.
    #[test]
    fn a_claim_told_of_no_shard_looks_again_before_it_waits() -> TestResult {
        let dir = TempDir::new("between")?;
        let config = QueueNodeConfig {
            shards: 4,
            schedule_poll: None,
            ..QueueNodeConfig::default()
        };
        let node = QueueNode::open(&dir.0, config)?;
        let router = node.router.as_ref().ok_or("missing router")?;
        let request = claim_req("jobs", None, 1, Some(0));
        let before = router.holders(&request, None);
        assert_eq!(before, []);
        create_one(&node, "jobs", "first", None, 0)?;
        create_one(&node, "jobs", "second", None, 0)?;
        let plan = ClaimPlan {
            partitions: None,
            holders: before.clone(),
            shares: None,
        };
        let packed = call_sync(|reply| {
            start_packed_routed(router, request.clone(), plan, None, None, reply);
        })??;
        assert_eq!(packed.len(), 1);
        let run = |reply| ClaimRun {
            router: Arc::downgrade(router),
            request: Arc::new(request),
            partitions: None,
            blocking: Blocking::Forever,
            reply,
            claimed: Vec::new(),
            failure: None,
            unknown: false,
            epoch: 0,
            rounds: 0,
            exhausted: ShardSet::default(),
            timed: ShardSet::default(),
            due: None,
            credits: None,
            woken: None,
        };
        let claimed = call_sync(|reply| attempt(router, Box::new(run(reply)), Some(before)))??;
        assert_eq!(claimed.len(), 1);
        Ok(())
    }

    #[test]
    fn governed_single_partition_short_claim_releases_unused_credits() -> TestResult {
        let dir = TempDir::new("gov-short")?;
        let node = QueueNode::open(
            &dir.0,
            QueueNodeConfig {
                shards: 4,
                schedule_poll: None,
                ..QueueNodeConfig::default()
            },
        )?;
        let states = Term::Map(vec![(
            b"queued".to_vec(),
            Term::Map(vec![(
                b"governance".to_vec(),
                Term::Map(vec![(
                    b"limits".to_vec(),
                    Term::Map(vec![(
                        b"running".to_vec(),
                        Term::Map(vec![
                            (b"limit".to_vec(), Term::Int(4)),
                            (b"enforcement".to_vec(), Term::text("strict_global")),
                        ]),
                    )]),
                )]),
            )]),
        )]);
        let set_cmd = flow::parse(
            "FLOW.POLICY.SET",
            &Term::Map(vec![
                (b"type".to_vec(), Term::text("gov-p")),
                (b"states".to_vec(), states),
            ]),
        )?;
        let _ = call_sync(|reply| node.execute(set_cmd, reply))??;

        // Only 1 Flow in partition "p1", request limit = 4 -> 3 unused credits must release!
        create_one(&node, "gov-p", "only-1", Some(b"p1"), 0)?;
        let claimed = call_sync(|reply| {
            QueueService::claim_due_packed(
                &node,
                claim_req("gov-p", Some(vec![b"p1".to_vec()]), 4, None),
                reply,
            );
        })??;
        assert_eq!(claimed.len(), 1);

        // Wait briefly for async unused-credit release, then verify 3 more can still claim.
        create_one(&node, "gov-p", "f2", Some(b"p1"), 0)?;
        create_one(&node, "gov-p", "f3", Some(b"p1"), 0)?;
        create_one(&node, "gov-p", "f4", Some(b"p1"), 0)?;
        std::thread::sleep(Duration::from_millis(30));
        let more = call_sync(|reply| {
            QueueService::claim_due_packed(
                &node,
                claim_req("gov-p", Some(vec![b"p1".to_vec()]), 3, None),
                reply,
            );
        })??;
        assert_eq!(more.len(), 3);
        Ok(())
    }
}
