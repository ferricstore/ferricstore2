use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use wf_application::authorization::attempts::{Limiter, MAX_ATTEMPTS};
use wf_application::authorization::{
    AccessService, Credential, Refusal as Denied, Session, Users, parse_rule,
};
use wf_application::commands::flow::{FlowCommand, FlowService, Term};
use wf_application::commands::queue::{
    ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome, QueueService, Reply,
    ServiceError,
};

use crate::error::Refusal;
use crate::middleware::sessions::Keep;

use super::Gate;

mod limits;
mod protected;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// "alice:secret", "alice:wrong" and "default:".
const ALICE: &[u8] = b"Basic YWxpY2U6c2VjcmV0";
const WRONG: &[u8] = b"Basic YWxpY2U6d3Jvbmc=";
const DEFAULT: &[u8] = b"Basic ZGVmYXVsdDo=";

/// alice, with a stand-in hash: the password thread here takes `secret`.
const RULES: [&str; 4] = ["on", "#pbkdf2-sha256$1$AA$AA", "+@flow", "~*"];

/// A sign-in the password thread has not answered.
type Held = (Option<Session>, Reply<Option<Session>>);

/// The node's users and its password thread.
#[derive(Default)]
struct Node {
    users: Users,
    /// Passwords the thread checked.
    checks: AtomicUsize,
    /// Sign-ins wait here to be answered, when it holds them.
    held: Mutex<Option<Vec<Held>>>,
    /// The thread is gone: it drops what it is asked.
    gone: AtomicBool,
    /// The limiter the node counts every transport's attempts in.
    attempts: Option<Arc<Limiter>>,
    /// As many sign-ins wait for the thread as may: it takes no more.
    full: AtomicBool,
}

impl Node {
    fn with_alice() -> TestResult<Arc<Self>> {
        let node = Arc::new(Self::default());
        node.alice(&RULES)?;
        Ok(node)
    }

    /// alice as these rules make her, changed from what she was.
    fn alice(&self, rules: &[&str]) -> TestResult {
        let rules = rules
            .iter()
            .map(|rule| parse_rule(rule.as_bytes()))
            .collect::<Result<Vec<_>, _>>()?;
        let mut alice = self.users.get(b"alice").unwrap_or_default();
        alice.apply(&rules)?;
        self.users.put(b"alice", Some(alice));
        Ok(())
    }

    fn checks(&self) -> usize {
        self.checks.load(Ordering::SeqCst)
    }

    /// Holds sign-ins until [`Self::release`].
    fn hold(&self) {
        *self.held.lock().unwrap_or_else(PoisonError::into_inner) = Some(Vec::new());
    }

    /// Sign-ins held now.
    fn waiting(&self) -> usize {
        let held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.as_ref().map_or(0, Vec::len)
    }

    /// Answers the held sign-ins and holds no more.
    fn release(&self) {
        let held = self
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        for (session, reply) in held.unwrap_or_default() {
            reply(Ok(session));
        }
    }
}

impl QueueService for Node {
    fn create(&self, _request: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        reply(Err(ServiceError::Unavailable));
    }

    fn claim(&self, _request: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
        reply(Err(ServiceError::Unavailable));
    }

    fn complete(&self, _completions: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
        reply(Err(ServiceError::Unavailable));
    }
}

impl FlowService for Node {
    fn execute(&self, _command: FlowCommand, reply: Reply<Term>) {
        reply(Err(ServiceError::Unavailable));
    }
}

impl AccessService for Node {
    fn session(&self) -> Session {
        self.users.open()
    }

    fn current(&self, session: &mut Session) -> bool {
        self.users.current(session)
    }

    fn check(&self, session: &Session, command: &str) -> Result<(), Denied> {
        self.users.check(session, command, 0)
    }

    fn attempts(&self) -> Option<Arc<Limiter>> {
        self.attempts.clone()
    }

    fn authenticate(&self, name: &[u8], password: Vec<u8>, reply: Reply<Option<Session>>) {
        if self.gone.load(Ordering::SeqCst) {
            return drop(reply);
        }
        if self.full.load(Ordering::SeqCst) {
            return reply(Err(ServiceError::NoAuth("ERR come back".to_owned())));
        }
        self.checks.fetch_add(1, Ordering::SeqCst);
        let session = match self.users.credential(name, 0) {
            Credential::Refused => None,
            Credential::Open(session) => Some(session),
            Credential::Hash(_, session) | Credential::Digest(_, session) => {
                (password == b"secret").then_some(session)
            }
        };
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(held) = held.as_mut() {
            held.push((session, reply));
        } else {
            drop(held);
            reply(Ok(session));
        }
    }
}

const KEEP: Keep = Keep {
    ttl: Duration::from_secs(300),
    max_entries: 16,
};

fn gate(node: &Arc<Node>, keep: Option<Keep>) -> Result<Arc<Gate>, String> {
    Gate::new(Arc::clone(node) as Arc<_>, keep)
}

fn peer(last: u8) -> IpAddr {
    IpAddr::from([10, 0, 0, last])
}

/// Runs `work` on a runtime of its own.
fn run<T>(work: impl Future<Output = TestResult<T>>) -> TestResult<T> {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?
        .block_on(work)
}

/// Waits until the password thread holds a sign-in.
async fn held(node: &Node) -> TestResult {
    for _ in 0..10_000 {
        if node.waiting() > 0 {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
    Err("no sign-in reached the password thread".into())
}

#[test]
fn a_request_without_usable_credentials_is_unauthenticated() -> TestResult {
    let node = Node::with_alice()?;
    let gate = gate(&node, Some(KEEP))?;
    run(async {
        for header in [None, Some(&b"Bearer token"[..]), Some(b"Basic !!!!")] {
            assert_eq!(
                gate.admit(peer(1), header).await,
                Err(Refusal::Unauthenticated)
            );
        }
        assert_eq!(node.checks(), 0, "nothing reached the password thread");
        Ok(())
    })
}

#[test]
fn a_right_password_signs_in_once_and_its_session_is_kept() -> TestResult {
    let node = Node::with_alice()?;
    let gate = gate(&node, Some(KEEP))?;
    run(async {
        let session = gate.admit(peer(1), Some(ALICE)).await?;
        assert_eq!(session.user(), b"alice");
        // From any address: the credentials name the session.
        let again = gate.admit(peer(2), Some(ALICE)).await?;
        assert_eq!(again.user(), b"alice");
        assert_eq!(node.checks(), 1, "the second request checked no password");
        // A user with no password signs in with any.
        let default = gate.admit(peer(1), Some(DEFAULT)).await?;
        assert_eq!(default.user(), b"default");
        Ok(())
    })
}

#[test]
fn without_keeping_every_request_signs_in() -> TestResult {
    let node = Node::with_alice()?;
    let gate = gate(&node, None)?;
    run(async {
        gate.admit(peer(1), Some(ALICE)).await?;
        gate.admit(peer(1), Some(ALICE)).await?;
        assert_eq!(node.checks(), 2);
        Ok(())
    })
}

#[test]
fn a_wrong_password_is_never_kept_and_its_attempts_are_limited() -> TestResult {
    let node = Node::with_alice()?;
    let gate = gate(&node, Some(KEEP))?;
    run(async {
        let attempts = usize::try_from(MAX_ATTEMPTS)?;
        for _ in 0..attempts {
            assert_eq!(
                gate.admit(peer(1), Some(WRONG)).await,
                Err(Refusal::Unauthenticated)
            );
        }
        assert_eq!(node.checks(), attempts, "each one checked the password");
        let Err(Refusal::RateLimited { retry_after_ms }) = gate.admit(peer(1), Some(WRONG)).await
        else {
            return Err("the eleventh attempt was not limited".into());
        };
        assert!((1..=60_000).contains(&retry_after_ms), "{retry_after_ms}");
        assert_eq!(node.checks(), attempts, "a limited attempt checks nothing");
        // The limit is that address's and that user's: the right password
        // from it is refused too, and from another it signs in.
        assert!(matches!(
            gate.admit(peer(1), Some(ALICE)).await,
            Err(Refusal::RateLimited { .. })
        ));
        assert_eq!(gate.admit(peer(2), Some(ALICE)).await?.user(), b"alice");
        Ok(())
    })
}

#[test]
fn a_sign_in_clears_the_attempts_before_it() -> TestResult {
    let node = Node::with_alice()?;
    let gate = gate(&node, None)?;
    run(async {
        let attempts = usize::try_from(MAX_ATTEMPTS)?;
        for _ in 0..attempts.saturating_sub(1) {
            assert!(gate.admit(peer(1), Some(WRONG)).await.is_err());
        }
        gate.admit(peer(1), Some(ALICE)).await?;
        // The count started again: nine more wrong ones are still checked.
        for _ in 0..attempts.saturating_sub(1) {
            assert_eq!(
                gate.admit(peer(1), Some(WRONG)).await,
                Err(Refusal::Unauthenticated)
            );
        }
        Ok(())
    })
}

#[test]
fn a_kept_session_ends_once_its_user_s_password_changes() -> TestResult {
    let node = Node::with_alice()?;
    let gate = gate(&node, Some(KEEP))?;
    run(async {
        gate.admit(peer(1), Some(ALICE)).await?;
        // Another hash: the kept session no longer holds, and the password
        // is checked again.
        node.alice(&["#pbkdf2-sha256$1$AA$BB"])?;
        gate.admit(peer(1), Some(ALICE)).await?;
        assert_eq!(node.checks(), 2);
        // And kept again from there.
        gate.admit(peer(1), Some(ALICE)).await?;
        assert_eq!(node.checks(), 2);
        // Removed, she signs in no more.
        node.users.put(b"alice", None);
        assert_eq!(
            gate.admit(peer(1), Some(ALICE)).await,
            Err(Refusal::Unauthenticated)
        );
        Ok(())
    })
}

#[test]
fn a_changed_rule_reaches_a_kept_session() -> TestResult {
    let node = Node::with_alice()?;
    let gate = gate(&node, Some(KEEP))?;
    run(async {
        let session = gate.admit(peer(1), Some(ALICE)).await?;
        assert_eq!(node.check(&session, "FLOW.GET"), Ok(()));
        node.alice(&["-flow.get"])?;
        let session = gate.admit(peer(1), Some(ALICE)).await?;
        assert_eq!(node.checks(), 1, "her password did not change");
        assert!(node.check(&session, "FLOW.GET").is_err());
        Ok(())
    })
}

#[test]
fn requests_that_arrive_together_share_one_sign_in() -> TestResult {
    let node = Node::with_alice()?;
    let gate = gate(&node, Some(KEEP))?;
    run(async {
        node.hold();
        // More than the attempt limit, all from one address.
        let together = usize::try_from(MAX_ATTEMPTS)?.saturating_mul(3);
        let requests: Vec<_> = (0..together)
            .map(|_| {
                let gate = Arc::clone(&gate);
                tokio::spawn(async move { gate.admit(peer(1), Some(ALICE)).await })
            })
            .collect();
        held(&node).await?;
        // Everyone has joined the one sign-in before it is answered.
        for _ in 0..together {
            tokio::task::yield_now().await;
        }
        node.release();
        for request in requests {
            assert_eq!(request.await??.user(), b"alice");
        }
        assert_eq!(node.checks(), 1);
        Ok(())
    })
}

#[test]
fn a_sign_in_lands_though_the_request_that_led_it_is_gone() -> TestResult {
    let node = Node::with_alice()?;
    let gate = gate(&node, Some(KEEP))?;
    run(async {
        node.hold();
        let leader = {
            let gate = Arc::clone(&gate);
            tokio::spawn(async move { gate.admit(peer(1), Some(ALICE)).await })
        };
        held(&node).await?;
        // Its client went away.
        leader.abort();
        assert!(leader.await.is_err());
        node.release();
        // The session was kept all the same.
        gate.admit(peer(1), Some(ALICE)).await?;
        assert_eq!(node.checks(), 1);
        Ok(())
    })
}

#[test]
fn a_node_that_cannot_check_a_password_answers_unavailable() -> TestResult {
    let node = Node::with_alice()?;
    let gate = gate(&node, Some(KEEP))?;
    run(async {
        node.gone.store(true, Ordering::SeqCst);
        assert_eq!(
            gate.admit(peer(1), Some(ALICE)).await,
            Err(Refusal::AuthenticationUnavailable)
        );
        // Back, the next request signs in: nothing was kept of the failure.
        node.gone.store(false, Ordering::SeqCst);
        assert_eq!(gate.admit(peer(1), Some(ALICE)).await?.user(), b"alice");
        Ok(())
    })
}
