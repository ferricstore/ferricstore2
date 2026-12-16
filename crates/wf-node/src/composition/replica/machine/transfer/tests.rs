//! Multi-shard group snapshot rollback tests (ADR-022): a failed export
//! forgets tracked parts on every shard so the next retry succeeds at once.

#[cfg(test)]
mod suite {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc;
    use std::time::Duration;

    use wf_application::commands::flow::{self, FlowService, Term};
    use wf_application::commands::queue::{
        ClaimFlows, ClaimGovernance, CompleteFlow, CreateFlows, NewFlow, QueueService, Reply,
        ServiceError,
    };
    use wf_ports::consensus::log::{Capture, SnapshotStore};
    use wf_storage::snapshot::files::group::GroupSnapshots;

    use super::super::{export, install};
    use crate::composition::{QueueNode, QueueNodeConfig};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> TestResult<Self> {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "wf-transfer-{tag}-{}-{nanos}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&path)?;
            Ok(Self(path))
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            drop(std::fs::remove_dir_all(&self.0));
        }
    }

    fn call<T: Send + 'static>(
        start: impl FnOnce(Reply<T>),
    ) -> TestResult<Result<T, ServiceError>> {
        let (tx, rx) = mpsc::channel();
        start(Box::new(move |res| {
            let _sent = tx.send(res);
        }));
        Ok(rx.recv_timeout(Duration::from_secs(20))?)
    }

    fn get_flow(node: &QueueNode, id: &str) -> TestResult<Term> {
        let options = Term::Map(vec![
            (b"id".to_vec(), Term::text(id)),
            (b"full".to_vec(), Term::Bool(true)),
        ]);
        let command = flow::parse("FLOW.GET", &options)?;
        Ok(call(|reply| node.execute(command, reply))??)
    }

    fn finish_across_shards(node: &QueueNode, count: usize) -> TestResult<Vec<String>> {
        let payload = vec![b'x'; 256];
        let mut keys = Vec::with_capacity(count);
        let mut flows = Vec::with_capacity(count);
        for idx in 0..count {
            let id = format!("f-{idx:04}");
            keys.push(id.clone());
            flows.push(NewFlow {
                id: id.into_bytes(),
                partition: None,
                payload: Some(payload.clone()),
            });
        }
        let created = call(|reply| {
            node.create(
                CreateFlows {
                    flow_type: b"job".to_vec(),
                    state: b"queued".to_vec(),
                    run_at_ms: None,
                    priority: 0,
                    flows,
                },
                reply,
            );
        })??;
        assert_eq!(created.len(), count);
        assert!(created.iter().all(Result::is_ok));

        let mut completed = 0;
        while completed < count {
            let claimed = call(|reply| {
                node.claim(
                    ClaimFlows {
                        flow_type: b"job".to_vec(),
                        states: vec![b"queued".to_vec()],
                        worker: b"w1".to_vec(),
                        lease_ms: 60_000,
                        limit: 256,
                        priority: None,
                        partitions: None,
                        any_partition: true,
                        reclaim: None,
                        block_ms: None,
                        cancellation: None,
                        now_ms: None,
                        records: None,
                        governance: ClaimGovernance::default(),
                    },
                    reply,
                );
            })??;
            assert!(!claimed.is_empty(), "expected claimable flows");
            let completions: Vec<CompleteFlow> = claimed
                .into_iter()
                .map(|job| CompleteFlow {
                    id: job.id,
                    partition: Some(job.partition),
                    lease_token: job.lease_token,
                    fence: job.fence,
                    result: None,
                })
                .collect();
            completed += completions.len();
            let outcomes = call(|reply| node.complete(completions, reply))??;
            assert!(outcomes.iter().all(Result::is_ok));
        }

        for _ in 0..2 {
            std::thread::sleep(Duration::from_millis(350));
            for id in &keys {
                let _ = get_flow(node, id)?;
            }
        }
        Ok(keys)
    }

    /// Parts in place and parts still staged (`.part.tmp`).
    fn staged_count(dir: &std::path::Path) -> TestResult<usize> {
        let Ok(entries) = std::fs::read_dir(dir.join("parts")) else {
            return Ok(0);
        };
        let mut count = 0;
        for entry in entries {
            let name = entry?.file_name();
            let name = name.to_string_lossy();
            if name.ends_with(".part") || name.ends_with(".part.tmp") {
                count += 1;
            }
        }
        Ok(count)
    }

    fn part_count(dir: &std::path::Path) -> TestResult<usize> {
        let Ok(entries) = std::fs::read_dir(dir.join("parts")) else {
            return Ok(0);
        };
        let mut count = 0;
        for entry in entries {
            if entry?.file_name().to_string_lossy().ends_with(".part") {
                count += 1;
            }
        }
        Ok(count)
    }

    /// When a multi-shard group snapshot fails after `write_to` (for instance,
    /// `sink.finish()` fails and `Sink::drop` deletes the parts it wrote),
    /// dropping `Exported` without calling `committed()` sends `ForgetParts` to
    /// every shard so the very next snapshot retry succeeds immediately instead
    /// of cascading missing-part retries across shards.
    #[test]
    fn failed_export_forgets_parts_across_all_shards_so_next_retry_succeeds_immediately()
    -> TestResult {
        let root = TempDir::new("rollback")?;
        let cfg = QueueNodeConfig {
            shards: 4,
            snapshot_segments: 0,
            schedule_poll: None,
            ..QueueNodeConfig::default()
        };
        let node = QueueNode::open(&root.0.join("src"), cfg)?;
        let keys = finish_across_shards(&node, 512)?;
        let router = node.router.as_ref().ok_or("running node router")?;

        let snap_dir = root.0.join("snaps");
        let store = GroupSnapshots::open(&snap_dir)?;

        // Attempt 1: every shard writes a `.part`, then the sink fails before
        // finish (dropping the sink deletes all unshared parts) and capture is
        // NOT committed.
        {
            let mut capture: Box<dyn Capture> = Box::new(export(router));
            let mut sink = store.create(1)?;
            capture.write_to(&mut *sink)?;
            let staged = staged_count(&snap_dir)?;
            assert!(
                staged > 0,
                "attempt 1 staged no parts: nothing to roll back"
            );
            drop(sink);
            drop(capture);
        }
        assert_eq!(part_count(&snap_dir)?, 0, "failed sink removed its parts");

        // Attempt 2: MUST succeed on the very first retry with zero reuse misses.
        let mut capture2: Box<dyn Capture> = Box::new(export(router));
        let mut sink2 = store.create(2)?;
        capture2.write_to(&mut *sink2)?;
        let _len = sink2.finish()?;
        capture2.committed();
        store.adopt(2)?;
        let parts_after_2 = part_count(&snap_dir)?;
        assert!(
            parts_after_2 >= 4,
            "expected at least one part per shard, got {parts_after_2}"
        );

        // Attempt 3: after a committed snapshot, parts are reused without creating more.
        let mut capture3: Box<dyn Capture> = Box::new(export(router));
        let mut sink3 = store.create(3)?;
        capture3.write_to(&mut *sink3)?;
        let _len = sink3.finish()?;
        capture3.committed();
        store.adopt(3)?;
        assert_eq!(
            part_count(&snap_dir)?,
            parts_after_2,
            "committed snapshot parts must be reused on the next export"
        );

        // Install snapshot 3 into a fresh 4-shard node and verify all Flows survive.
        let dst = QueueNode::open(&root.0.join("dst"), cfg)?;
        let dst_router = dst.router.as_ref().ok_or("dst router")?;
        install(dst_router, store.open(3)?)?;
        for id in &keys {
            let term = get_flow(&dst, id)?;
            assert!(
                !matches!(term, Term::Nil),
                "flow {id} missing after install"
            );
        }
        Ok(())
    }
}
