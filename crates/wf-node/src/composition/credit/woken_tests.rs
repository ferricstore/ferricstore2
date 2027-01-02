//! A governed claim that ends, or waits for a credit, leaves the Flow it was
//! woken for to the next waiter (ADR-013).

#[cfg(test)]
mod suite {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::mpsc::{self, Receiver};
    use std::time::{Duration, Instant};

    use wf_application::commands::flow::{self, FlowService, Term};
    use wf_application::commands::queue::{
        Cancellation, ClaimFlows, ClaimedFlow, CreateFlows, NewFlow, QueueService, Reply,
        ServiceError,
    };

    use crate::supervision::waiters::{Arrival, ArrivalPartition, Parked, Wake, Woken};

    use super::super::super::router::Router;
    use super::super::super::{QueueNode, QueueNodeConfig};
    use super::super::park::{Blocking, ParkedGoverned};
    use super::super::{Cache, ClaimReply};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
    type Taken = Result<Vec<ClaimedFlow>, ServiceError>;

    const PATIENCE: Duration = Duration::from_secs(5);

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

    fn call<T: Send + 'static>(send: impl FnOnce(Reply<T>)) -> TestResult<T> {
        let (sender, receiver) = mpsc::channel();
        send(Box::new(move |result| {
            let _sent = sender.send(result);
        }));
        Ok(receiver.recv_timeout(PATIENCE)??)
    }

    fn map(entries: Vec<(&str, Term)>) -> Term {
        let entries = entries.into_iter();
        Term::Map(
            entries
                .map(|(key, value)| (key.as_bytes().to_vec(), value))
                .collect(),
        )
    }

    /// A claim of `flow_type` that waits for one Flow, spending a credit of
    /// `scope` if one is given.
    fn waiting(flow_type: &str, scope: Option<&str>) -> TestResult<ClaimFlows> {
        let mut entries = vec![
            ("type", Term::text(flow_type)),
            ("state", Term::text("queued")),
            ("worker", Term::text("w")),
            ("limit", Term::Int(1)),
            ("block_ms", Term::Int(0)),
        ];
        if let Some(scope) = scope {
            entries.extend([
                ("governance_limit_scope", Term::text(scope)),
                ("governance_shard_id", Term::Int(0)),
            ]);
        }
        Ok(flow::claim::parse("FLOW.CLAIM_DUE", &map(entries))?.request)
    }

    fn arrival() -> Woken {
        Woken {
            arrival: Arc::new(Arrival {
                flow_type: b"jobs".to_vec(),
                state: b"queued".to_vec(),
                priority: 0,
                partition: ArrivalPartition::Auto,
                count: 1,
                lost: false,
            }),
            before: 0,
        }
    }

    impl Node {
        fn open(tag: &str) -> TestResult<Self> {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos();
            let name = format!("wf-credit-woken-{}-{nanos}-{tag}", std::process::id());
            let path = std::env::temp_dir().join(name);
            std::fs::create_dir(&path)?;
            let config = QueueNodeConfig {
                shards: 1,
                schedule_poll: None,
                ..QueueNodeConfig::default()
            };
            let node = Some(QueueNode::open(&path, config)?);
            Ok(Self { node, path })
        }

        fn get(&self) -> TestResult<&QueueNode> {
            Ok(self.node.as_ref().ok_or("the node is closed")?)
        }

        fn router(&self) -> TestResult<&Arc<Router>> {
            Ok(self.get()?.router.as_ref().ok_or("no router")?)
        }

        fn run(&self, name: &str, entries: Vec<(&str, Term)>) -> TestResult {
            let command = flow::parse(name, &map(entries))?;
            let node = self.get()?;
            call(|reply| node.execute(command, reply)).map(drop)
        }

        fn create(&self, flow_type: &str) -> TestResult {
            let request = CreateFlows {
                flow_type: flow_type.into(),
                state: b"queued".to_vec(),
                run_at_ms: None,
                priority: 0,
                flows: vec![NewFlow {
                    id: format!("{flow_type}-1").into_bytes(),
                    partition: None,
                    payload: None,
                }],
            };
            let node = self.get()?;
            let made = call(|reply| node.create(request, reply))?;
            assert_eq!(made, [Ok(())], "{flow_type}");
            Ok(())
        }

        fn claim(&self, request: ClaimFlows) -> TestResult<Receiver<Taken>> {
            let (sender, receiver) = mpsc::channel();
            let reply = move |result| {
                let _sent = sender.send(result);
            };
            QueueService::claim(self.get()?, request, Box::new(reply));
            Ok(receiver)
        }

        /// Returns once `count` claims wait.
        fn parked(&self, count: usize) -> TestResult {
            let until = Instant::now() + PATIENCE;
            let waiters = &self.router()?.waiters;
            while waiters.live_count() != count && Instant::now() < until {
                std::thread::sleep(Duration::from_millis(1));
            }
            if waiters.live_count() != count {
                return Err("the claim did not park".into());
            }
            Ok(())
        }

        /// Parks a claim that only tells what it is woken with.
        fn listens(&self) -> TestResult<Receiver<Wake>> {
            self.listens_at(1)
        }

        /// Parks a listener and waits until `expected` total claims are parked.
        fn listens_at(&self, expected: usize) -> TestResult<Receiver<Wake>> {
            let (sender, receiver) = mpsc::channel();
            let request = waiting("jobs", None)?;
            let waiters = &self.router()?.waiters;
            waiters.park(Parked::for_claim(
                &request,
                None,
                waiters.epoch_for(&request.flow_type),
                (None, None, None),
                Box::new(move |wake| {
                    let _sent = sender.send(wake);
                }),
            ));
            self.parked(expected)?;
            Ok(receiver)
        }

        /// A waiting claim with a policy's limit that ends when it is woken.
        fn ending(&self, blocking: Blocking, cancelled: bool) -> TestResult<ParkedGoverned> {
            let stop = Cancellation::new();
            if cancelled {
                stop.cancel();
            }
            let request = ClaimFlows {
                cancellation: Some(stop),
                ..waiting("jobs", None)?
            };
            Ok(ParkedGoverned::new(
                Arc::downgrade(self.router()?),
                Cache::default(),
                request,
                None,
                blocking,
                ClaimReply::Unpacked(Box::new(|_| {})),
            ))
        }
    }

    /// How a claim that was woken for a Flow goes on.
    type Goes = fn(ParkedGoverned);

    #[test]
    fn a_claim_that_ends_before_it_looks_wakes_the_next() -> TestResult {
        let from_empty: Goes = |task| task.resume_after_empty_park(Wake::Arrived(arrival()));
        let with_a_credit: Goes = |mut task| {
            task.woken = Some(arrival());
            task.resume(&Wake::Retry);
        };
        let without_one: Goes = |mut task| {
            task.woken = Some(arrival());
            task.resume(&Wake::Cancelled);
        };
        let over = Blocking::Until(Instant::now());
        let cases = [
            ("cancelled", from_empty, Blocking::Forever, true),
            ("over", from_empty, over, false),
            (
                "cancelled with a credit",
                with_a_credit,
                Blocking::Forever,
                true,
            ),
            ("over with a credit", with_a_credit, over, false),
            (
                "cancelled without a credit",
                without_one,
                Blocking::Forever,
                true,
            ),
        ];
        let node = Node::open("ends")?;
        for (case, goes, blocking, cancelled) in cases {
            let next = node.listens()?;
            goes(node.ending(blocking, cancelled)?);
            let Wake::Arrived(woken) = next.recv_timeout(PATIENCE).map_err(|_| case)? else {
                return Err(format!("{case}: told of no Flow").into());
            };
            assert_eq!(woken.arrival, arrival().arrival, "{case}");
        }
        Ok(())
    }

    /// The first waits for its own limit then, which the next does not need.
    #[test]
    fn a_claim_that_waits_for_a_credit_leaves_its_flow_to_others() -> TestResult {
        let node = Node::open("credit")?;
        let lease = [("amount", 1), ("limit", 1), ("ttl_ms", 60_000)];
        let lease = lease.map(|(key, value)| (key, Term::Int(value)));
        let scope = [("scope", Term::text("s")), ("shard_id", Term::Int(0))];
        node.run("FLOW.LIMIT.LEASE", scope.into_iter().chain(lease).collect())?;
        let first = node.claim(waiting("jobs", Some("s"))?)?;
        node.parked(1)?;
        let next = node.claim(waiting("jobs", None)?)?;
        node.parked(2)?;
        // Work of another type takes the only credit.
        node.create("other")?;
        let other = node.claim(waiting("other", Some("s"))?)?;
        let other = other
            .recv_timeout(PATIENCE)
            .map_err(|_| "no credit for the other")??;
        assert_eq!(other.len(), 1);
        node.create("jobs")?;
        let taken = next
            .recv_timeout(PATIENCE)
            .map_err(|_| "the next heard nothing")??;
        assert_eq!(taken.len(), 1);
        assert_eq!(first.try_recv(), Err(mpsc::TryRecvError::Empty));
        Ok(())
    }

    /// Parking on credit exhaustion (`park_exhausted` and `try_park_if_queued`)
    /// in a mixed bucket moves the wake token out instead of cloning it, so a
    /// subsequent cancellation does not pass a duplicate wake on to another
    /// waiter.
    #[test]
    fn credit_park_does_not_duplicate_wake_token_in_mixed_bucket() -> TestResult {
        let node = Node::open("no-dup")?;
        let lease = [("amount", 1), ("limit", 1), ("ttl_ms", 60_000)];
        let lease = lease.map(|(key, value)| (key, Term::Int(value)));
        let scope = [("scope", Term::text("s")), ("shard_id", Term::Int(0))];
        node.run("FLOW.LIMIT.LEASE", scope.into_iter().chain(lease).collect())?;
        // Consume the single credit with another flow type.
        node.create("other")?;
        let held = node.claim(waiting("other", Some("s"))?)?;
        assert_eq!(held.recv_timeout(PATIENCE)??.len(), 1);

        let first_cancel = Cancellation::new();
        let second_cancel = Cancellation::new();
        let mut first_req = waiting("jobs", Some("s"))?;
        first_req.cancellation = Some(first_cancel.clone());
        let mut second_req = waiting("jobs", Some("s"))?;
        second_req.cancellation = Some(second_cancel.clone());
        let first_claim = node.claim(first_req)?;
        node.parked(1)?;
        let second_claim = node.claim(second_req)?;
        node.parked(2)?;
        let first_listener = node.listens_at(3)?;
        let second_listener = node.listens_at(4)?;

        // One arrival wakes first_claim -> `park_exhausted` -> passes the single
        // token to second_claim -> `try_park_if_queued` -> passes it to first_listener.
        node.create("jobs")?;
        assert!(matches!(
            first_listener.recv_timeout(PATIENCE),
            Ok(Wake::Arrived(_))
        ));

        // Cancelling both credit-parked claims must NOT re-emit their moved wake tokens.
        first_cancel.cancel();
        second_cancel.cancel();
        assert_eq!(first_claim.recv_timeout(PATIENCE)??.len(), 0);
        assert_eq!(second_claim.recv_timeout(PATIENCE)??.len(), 0);
        assert_eq!(
            second_listener.recv_timeout(Duration::from_millis(150)),
            Err(mpsc::RecvTimeoutError::Timeout)
        );
        Ok(())
    }
}
