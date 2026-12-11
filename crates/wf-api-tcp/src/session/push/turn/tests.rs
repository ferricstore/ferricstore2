use std::collections::HashSet;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::sync::mpsc::unbounded_channel;
use wf_application::authorization::{AccessService, Session};
use wf_application::commands::flow::{FlowCommand, FlowService, NodeService, Term};
use wf_application::commands::queue::{
    Cancellation, ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome, QueueService,
    Reply, ServiceError,
};

use super::super::super::budget::{ConnBudget, Node};
use super::super::super::{Connections, InFlight};
use super::super::Subscription;
use super::{BUSY_BACKOFF, RETRY_JITTER_MS, STATE_IDLE, jittered_delay, pump};
use crate::request::ClaimShape;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

struct FlakyClaimService {
    failures: usize,
    error_kind: fn() -> ServiceError,
    calls: AtomicUsize,
}

impl QueueService for FlakyClaimService {
    fn create(&self, _: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }

    fn claim(&self, _: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
        let attempt = self.calls.fetch_add(1, Ordering::AcqRel);
        if attempt < self.failures {
            return reply(Err((self.error_kind)()));
        }
        reply(Ok(vec![ClaimedFlow {
            id: b"job-1".to_vec(),
            partition: b"p0".to_vec(),
            lease_token: b"w:1:1".to_vec(),
            fence: 1,
            run_state: b"queued".to_vec(),
            record: None,
        }]));
    }

    fn complete(&self, _: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }
}

impl FlowService for FlakyClaimService {
    fn execute(&self, _: FlowCommand, reply: Reply<Term>) {
        reply(Ok(Term::Nil));
    }
}

impl AccessService for FlakyClaimService {}

fn make_subscription(
    service: Arc<dyn NodeService>,
    runtime: tokio::runtime::Handle,
) -> (
    Arc<Subscription>,
    tokio::sync::mpsc::UnboundedReceiver<super::super::super::connection::Outgoing>,
) {
    let guards = Connections::default();
    let node = Node::new(&guards);
    let budget = ConnBudget::new(InFlight::default(), guards, node);
    budget.add_subscription();
    let (outgoing, rx) = unbounded_channel();
    let sub = Arc::new(Subscription {
        id: 7,
        base_claim: ClaimFlows {
            flow_type: b"jobs".to_vec(),
            states: vec![b"queued".to_vec()],
            worker: b"worker-1".to_vec(),
            lease_ms: 30_000,
            limit: 1,
            now_ms: None,
            reclaim: None,
            priority: None,
            block_ms: Some(0),
            cancellation: None,
            partitions: None,
            any_partition: true,
            records: None,
            governance: wf_application::commands::queue::ClaimGovernance::default(),
        },
        shape: ClaimShape::Jobs,
        max_batch: 4,
        asked: AtomicUsize::new(4),
        credits: AtomicUsize::new(1),
        state: AtomicU8::new(STATE_IDLE),
        cancelled: Cancellation::new(),
        service,
        session: Mutex::new(Session::default()),
        outgoing,
        budget,
        runtime,
        registry: Weak::new(),
    });
    (sub, rx)
}

#[test]
fn too_many_waiting_retries_with_backoff_instead_of_terminating() -> TestResult {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    runtime.block_on(async {
        let svc = Arc::new(FlakyClaimService {
            failures: 2,
            error_kind: || ServiceError::TooManyWaiting,
            calls: AtomicUsize::new(0),
        });
        let (sub, mut rx) = make_subscription(
            Arc::clone(&svc) as Arc<_>,
            tokio::runtime::Handle::current(),
        );
        pump(&sub);
        let _msg = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .map_err(|_| "timed out waiting for retried push batch")?
            .ok_or("outgoing channel closed")?;
        assert!(!sub.cancelled.is_cancelled());
        assert_eq!(sub.credits.load(Ordering::Acquire), 0);
        assert_eq!(svc.calls.load(Ordering::Acquire), 3);
        sub.cancelled.cancel();
        Ok(())
    })
}

#[test]
fn non_retryable_error_still_terminates_subscription() -> TestResult {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    runtime.block_on(async {
        let svc = Arc::new(FlakyClaimService {
            failures: 5,
            error_kind: || ServiceError::Reroute,
            calls: AtomicUsize::new(0),
        });
        let (sub, mut rx) = make_subscription(
            Arc::clone(&svc) as Arc<_>,
            tokio::runtime::Handle::current(),
        );
        pump(&sub);
        let _msg = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .map_err(|_| "timed out waiting for terminated frame")?
            .ok_or("outgoing channel closed")?;
        assert!(sub.cancelled.is_cancelled());
        assert_eq!(sub.credits.load(Ordering::Acquire), 1);
        assert_eq!(svc.calls.load(Ordering::Acquire), 1);
        Ok(())
    })
}

#[test]
fn jittered_delay_is_deterministic_and_spreads_identical_sub_ids() {
    let base = BUSY_BACKOFF;
    let max = base.saturating_add(Duration::from_millis(RETRY_JITTER_MS));
    assert_eq!(
        jittered_delay(1, 0x1000, base),
        jittered_delay(1, 0x1000, base)
    );

    let mut by_addr = HashSet::new();
    for i in 0_usize..100 {
        let d = jittered_delay(1, i.saturating_mul(320), base);
        assert!(d >= base && d < max, "out of range: {d:?}");
        by_addr.insert(d);
    }
    assert!(
        by_addr.len() >= 25,
        "poor spread across addresses: {}",
        by_addr.len()
    );

    let mut by_id = HashSet::new();
    for id in 1_u64..=100 {
        let d = jittered_delay(id, 0, base);
        assert!(d >= base && d < max, "out of range: {d:?}");
        by_id.insert(d);
    }
    assert!(
        by_id.len() >= 25,
        "poor spread across sub ids: {}",
        by_id.len()
    );
}
