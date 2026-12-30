//! A waiting claim is woken for the partition it prefers, before claims that
//! have waited longer (ADR-050).

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::mpsc::{self, Receiver};
    use std::time::Duration;

    use wf_application::commands::flow::{self, FlowService, Term};
    use wf_application::commands::queue::{
        ClaimFlows, ClaimGovernance, CreateFlows, NewFlow, PackedClaimedFlows, PackedClaimedItem,
        Partition, Preference, QueueService, Reply, ServiceError,
    };

    use crate::composition::{QueueNode, QueueNodeConfig};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    const PATIENCE: Duration = Duration::from_secs(20);

    struct Node {
        node: Option<QueueNode>,
        path: PathBuf,
    }

    impl Drop for Node {
        fn drop(&mut self) {
            drop(self.node.take());
            let _removed = std::fs::remove_dir_all(&self.path);
        }
    }

    /// Calls the node and waits for its reply.
    fn call<T: Send + 'static>(
        start: impl FnOnce(Reply<T>),
    ) -> TestResult<Result<T, ServiceError>> {
        let (sender, receiver) = mpsc::channel();
        start(Box::new(move |result| {
            let _sent = sender.send(result);
        }));
        Ok(receiver.recv_timeout(PATIENCE)?)
    }

    fn preferring(names: &[&str]) -> ClaimFlows {
        let partitions = names.iter().map(|name| Partition::parse(name.as_bytes()));
        let prefer = Preference {
            partitions: partitions.collect(),
            states: Vec::new(),
            window_ms: 60_000,
            from_ms: None,
        };
        ClaimFlows {
            flow_type: b"jobs".to_vec(),
            states: vec![b"queued".to_vec()],
            worker: b"w".to_vec(),
            lease_ms: 30_000,
            limit: 1,
            priority: None,
            partitions: None,
            any_partition: true,
            prefer: (!names.is_empty()).then(|| Box::new(prefer)),
            reclaim: None,
            block_ms: Some(0),
            cancellation: None,
            now_ms: None,
            records: None,
            governance: ClaimGovernance::default(),
        }
    }

    fn ids(claimed: &PackedClaimedFlows) -> Vec<String> {
        let id = |item: &PackedClaimedItem| {
            String::from_utf8_lossy(item.id.slice(&claimed.data)).into_owned()
        };
        claimed.items.iter().map(id).collect()
    }

    impl Node {
        fn open(tag: &str) -> TestResult<Self> {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos();
            let name = format!("wf-prefer-wait-{}-{nanos}-{tag}", std::process::id());
            let path = std::env::temp_dir().join(name);
            std::fs::create_dir(&path)?;
            let config = QueueNodeConfig {
                shards: 4,
                schedule_poll: None,
                ..QueueNodeConfig::default()
            };
            let node = Some(QueueNode::open(&path, config)?);
            Ok(Self { node, path })
        }

        fn get(&self) -> TestResult<&QueueNode> {
            Ok(self.node.as_ref().ok_or("the node is closed")?)
        }

        fn parked(&self) -> TestResult<usize> {
            let router = self.get()?.router.as_ref().ok_or("no router")?;
            Ok(router.waiters.live_count())
        }

        /// Limits the running Flows of type `jobs`, so its claims are governed.
        fn govern(&self) -> TestResult {
            let map = |key: &str, value: Term| Term::Map(vec![(key.as_bytes().to_vec(), value)]);
            let running = map("running", map("limit", Term::Int(10)));
            let states = map("queued", map("governance", map("limits", running)));
            let policy = Term::Map(vec![
                (b"type".to_vec(), Term::text("jobs")),
                (b"states".to_vec(), states),
            ]);
            let command = flow::parse("FLOW.POLICY.SET", &policy)?;
            let node = self.get()?;
            call(|reply| node.execute(command, reply))??;
            Ok(())
        }

        /// Starts a claim of every partition that prefers `names`, and returns
        /// once it waits.
        fn wait(&self, names: &[&str]) -> TestResult<Receiver<Result<Vec<String>, ServiceError>>> {
            let before = self.parked()?;
            let (sender, receiver) = mpsc::channel();
            self.get()?.claim_due_packed(
                preferring(names),
                Box::new(move |result| {
                    let _sent = sender.send(result.map(|claimed| ids(&claimed)));
                }),
            );
            let waits = (0..20_000).any(|_| {
                std::thread::sleep(Duration::from_millis(1));
                self.parked().is_ok_and(|parked| parked > before)
            });
            if !waits {
                return Err("the claim did not park".into());
            }
            Ok(receiver)
        }

        fn create(&self, id: &str, partition: &str) -> TestResult {
            let request = CreateFlows {
                flow_type: b"jobs".to_vec(),
                state: b"queued".to_vec(),
                run_at_ms: None,
                priority: 0,
                flows: vec![NewFlow {
                    id: id.as_bytes().to_vec(),
                    partition: Some(partition.as_bytes().to_vec()),
                    payload: None,
                }],
            };
            let node = self.get()?;
            call(|reply| node.create(request, reply))??;
            Ok(())
        }
    }

    fn the_worker_that_prefers_it_takes_it(governed: bool) -> TestResult {
        let node = Node::open(if governed { "governed" } else { "plain" })?;
        if governed {
            node.govern()?;
        }
        let longest = node.wait(&[])?;
        let second = node.wait(&["b", "a"])?;
        let first = node.wait(&["a"])?;
        for (id, partition, worker) in [
            ("a1", "a", &first),
            ("a2", "a", &second),
            ("c1", "c", &longest),
        ] {
            node.create(id, partition)?;
            assert_eq!(worker.recv_timeout(PATIENCE)??, [id], "governed {governed}");
        }
        assert_eq!(node.parked()?, 0);
        Ok(())
    }

    #[test]
    fn a_waiting_claim_is_woken_for_what_it_prefers() -> TestResult {
        the_worker_that_prefers_it_takes_it(false)?;
        the_worker_that_prefers_it_takes_it(true)
    }
}
