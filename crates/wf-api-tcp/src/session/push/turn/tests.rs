use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::sync::mpsc::unbounded_channel;
use wf_application::authorization::{AccessService, KeyVisit, Refusal, Rule, Session, User, Users};
use wf_application::commands::flow::{FlowCommand, FlowService, NodeService, Term};
use wf_application::commands::queue::{
    Cancellation, ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome, QueueService,
    Reply, ServiceError,
};

use super::super::super::budget::{ConnBudget, Node};
use super::super::super::{Connections, InFlight};
use super::super::Subscription;
use super::{
    AUTH_GEN_UNCHECKED, BUSY_BACKOFF, RETRY_JITTER_MS, STATE_IDLE, add_credits, jittered_delay,
    pump,
};
use crate::request::ClaimShape;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn test_rt() -> TestResult<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?)
}

fn one_claimed_flow() -> Vec<ClaimedFlow> {
    vec![ClaimedFlow {
        id: b"job-1".to_vec(),
        partition: b"p0".to_vec(),
        lease_token: b"w:1:1".to_vec(),
        fence: 1,
        run_state: b"queued".to_vec(),
        record: None,
    }]
}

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
        reply(Ok(one_claimed_flow()));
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

fn make_subscription_with_session(
    service: Arc<dyn NodeService>,
    session: Session,
    max_batch: usize,
    credits: usize,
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
            limit: max_batch,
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
        max_batch,
        asked: AtomicUsize::new(max_batch),
        credits: AtomicUsize::new(credits),
        state: AtomicU8::new(STATE_IDLE),
        cancelled: Cancellation::new(),
        service,
        session: Mutex::new(session),
        checked_auth_gen: AtomicU64::new(AUTH_GEN_UNCHECKED),
        outgoing,
        budget,
        runtime,
        registry: Weak::new(),
    });
    (sub, rx)
}

fn make_subscription(
    service: Arc<dyn NodeService>,
    runtime: tokio::runtime::Handle,
) -> (
    Arc<Subscription>,
    tokio::sync::mpsc::UnboundedReceiver<super::super::super::connection::Outgoing>,
) {
    make_subscription_with_session(service, Session::default(), 4, 1, runtime)
}

#[test]
fn too_many_waiting_retries_with_backoff_instead_of_terminating() -> TestResult {
    test_rt()?.block_on(async {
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
    test_rt()?.block_on(async {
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

struct CountingAuthService {
    auth_gen: AtomicU64,
    allowed: AtomicBool,
    check_calls: AtomicUsize,
    key_calls: AtomicUsize,
}

impl QueueService for CountingAuthService {
    fn create(&self, _: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }
    fn claim(&self, _: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
        reply(Ok(one_claimed_flow()));
    }
    fn complete(&self, _: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }
}

impl FlowService for CountingAuthService {
    fn execute(&self, _: FlowCommand, reply: Reply<Term>) {
        reply(Ok(Term::Nil));
    }
}

impl AccessService for CountingAuthService {
    fn auth_generation(&self) -> Option<u64> {
        Some(self.auth_gen.load(Ordering::Acquire))
    }

    fn check(&self, _: &Session, _: &str) -> Result<(), Refusal> {
        self.check_calls.fetch_add(1, Ordering::AcqRel);
        if self.allowed.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(Refusal::NoPerm("NOPERM revoked".to_owned()))
        }
    }

    fn check_keys_visit(&self, _: &Session, _: &str, _: KeyVisit<'_>) -> Result<(), Refusal> {
        self.key_calls.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }
}

#[test]
fn auth_generation_caches_session_check_and_rechecks_on_bump() -> TestResult {
    test_rt()?.block_on(async {
        let svc = Arc::new(CountingAuthService {
            auth_gen: AtomicU64::new(1),
            allowed: AtomicBool::new(true),
            check_calls: AtomicUsize::new(0),
            key_calls: AtomicUsize::new(0),
        });
        let (sub, mut rx) = make_subscription_with_session(
            Arc::clone(&svc) as Arc<_>,
            Session::default(),
            1,
            3,
            tokio::runtime::Handle::current(),
        );
        pump(&sub);
        for _ in 0..3 {
            let _msg = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .map_err(|_| "timed out waiting for batch")?
                .ok_or("channel closed")?;
        }
        assert!(!sub.cancelled.is_cancelled());
        assert_eq!(svc.check_calls.load(Ordering::Acquire), 1);
        assert_eq!(svc.key_calls.load(Ordering::Acquire), 1);

        // Bumping auth_generation forces a re-check and terminates on revocation.
        svc.allowed.store(false, Ordering::Release);
        svc.auth_gen.store(2, Ordering::Release);
        add_credits(&sub.credits, 1);
        pump(&sub);
        let _term = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .map_err(|_| "timed out waiting for termination frame")?
            .ok_or("channel closed")?;
        assert!(sub.cancelled.is_cancelled());
        assert_eq!(svc.check_calls.load(Ordering::Acquire), 2);
        Ok(())
    })
}

struct ExpiringUsersService {
    users: Users,
    now_ms: AtomicU64,
}

impl QueueService for ExpiringUsersService {
    fn create(&self, _: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }
    fn claim(&self, _: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
        reply(Ok(one_claimed_flow()));
    }
    fn complete(&self, _: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }
}

impl FlowService for ExpiringUsersService {
    fn execute(&self, _: FlowCommand, reply: Reply<Term>) {
        reply(Ok(Term::Nil));
    }
}

impl AccessService for ExpiringUsersService {
    fn current(&self, session: &mut Session) -> bool {
        self.users.current(session)
    }

    fn auth_generation(&self) -> Option<u64> {
        Some(self.users.generation())
    }

    fn check(&self, session: &Session, command: &str) -> Result<(), Refusal> {
        self.users
            .check(session, command, self.now_ms.load(Ordering::Acquire))
    }

    fn check_keys_visit(
        &self,
        session: &Session,
        command: &str,
        visit: KeyVisit<'_>,
    ) -> Result<(), Refusal> {
        self.users.check_keys_visit(session, command, visit)
    }
}

#[test]
fn expiring_user_never_skips_session_check_across_turns() -> TestResult {
    test_rt()?.block_on(async {
        let users = Users::default();
        let mut user = User::default_user();
        user.apply(&[Rule::ExpireAt(1_000)])?;
        users.put(b"default", Some(user));
        let session = users.open();
        let svc = Arc::new(ExpiringUsersService {
            users,
            now_ms: AtomicU64::new(500),
        });
        let (sub, mut rx) = make_subscription_with_session(
            Arc::clone(&svc) as Arc<_>,
            session,
            1,
            1,
            tokio::runtime::Handle::current(),
        );
        pump(&sub);
        let _batch = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .map_err(|_| "timed out waiting for first batch")?
            .ok_or("channel closed")?;
        assert!(!sub.cancelled.is_cancelled());

        // Clock crosses expiry without changing Users::generation().
        svc.now_ms.store(1_500, Ordering::Release);
        add_credits(&sub.credits, 1);
        pump(&sub);
        let _term = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .map_err(|_| "timed out waiting for expiry termination")?
            .ok_or("channel closed")?;
        assert!(sub.cancelled.is_cancelled());
        Ok(())
    })
}
