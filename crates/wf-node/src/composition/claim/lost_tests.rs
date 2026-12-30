//! A member that lost a round holds changes its group never took: a claim
//! that was on its way to a shard then is refused, also one that finds
//! nothing (ADR-018, ADR-065).

#[cfg(test)]
mod suite {
    use std::collections::BTreeMap;
    use std::path::Path;
    use std::sync::atomic::Ordering;
    use std::sync::{Arc, mpsc};
    use std::time::{Duration, Instant};

    use wf_application::commands::queue::{ClaimFlows, ClaimGovernance, Partition, ServiceError};
    use wf_consensus::group::MAX_FRAME_BYTES;

    use crate::composition::router::Router;
    use crate::composition::{QueueNode, QueueNodeConfig, Replica};
    use crate::supervision::shard::Request;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    const WAIT: Duration = Duration::from_secs(20);

    /// The one member of a group of its own, once it leads.
    fn member(root: &Path) -> TestResult<QueueNode> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let config = QueueNodeConfig {
            shards: 1,
            snapshot_segments: 0,
            schedule_poll: None,
            ..QueueNodeConfig::default()
        };
        let replica = Replica {
            id: 1,
            peers: BTreeMap::from([(1, listener.local_addr()?.to_string())]),
            voter: true,
            listener,
            snapshot_every: 0,
            keep_logs: 0,
            max_frame_bytes: MAX_FRAME_BYTES,
        };
        let node = QueueNode::open_replicated(root, config, replica)?;
        let until = Instant::now() + WAIT;
        while !node.leads() {
            if Instant::now() > until {
                return Err("the member does not lead".into());
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        Ok(node)
    }

    /// What the shard answers a claim of a type it holds no Flow of: how many
    /// it took.
    fn asked(router: &Router, packed: bool) -> TestResult<Result<usize, ServiceError>> {
        let request = Arc::new(ClaimFlows {
            flow_type: b"none".to_vec(),
            states: vec![b"queued".to_vec()],
            worker: b"w".to_vec(),
            lease_ms: 30_000,
            limit: 1,
            priority: None,
            partitions: None,
            any_partition: false,
            prefer: None,
            reclaim: None,
            block_ms: None,
            cancellation: None,
            now_ms: None,
            records: None,
            governance: ClaimGovernance::default(),
        });
        let (told, answer) = mpsc::channel();
        let partitions: Option<Arc<[Partition]>> = None;
        let (limit, credits) = (1, None);
        let request = if packed {
            Request::ClaimPacked {
                request,
                limit,
                partitions,
                credits,
                done: Box::new(move |claimed| {
                    let _sent = told.send(claimed.map(|flows| flows.len()));
                }),
            }
        } else {
            Request::Claim {
                request,
                limit,
                partitions,
                credits,
                done: Box::new(move |claimed| {
                    let _sent = told.send(claimed.map(|flows| flows.len()));
                }),
            }
        };
        // Past the node's own look at whether it serves, as a claim that had
        // it before the round was lost.
        router.send(0, request);
        Ok(answer.recv_timeout(WAIT)?)
    }

    #[test]
    fn a_member_that_lost_a_round_does_not_say_that_there_is_nothing() -> TestResult {
        let root = std::env::temp_dir().join(format!("wf-claim-lost-{}", std::process::id()));
        let node = member(&root)?;
        let router = node.router.as_ref().ok_or("no router")?;
        for packed in [false, true] {
            assert_eq!(asked(router, packed)?, Ok(0));
        }
        router.poisoned.store(true, Ordering::Release);
        for packed in [false, true] {
            assert_eq!(asked(router, packed)?, Err(ServiceError::Unavailable));
        }
        drop(node);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }
}
