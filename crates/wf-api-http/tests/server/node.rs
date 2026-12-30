//! The scripted node behind the listener under test.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use wf_application::authorization::touched::Touched;
use wf_application::authorization::{
    AccessService, Credential, Refusal, Session, SignedIn, User, Users, parse_rule,
};
use wf_application::commands::flow::{FlowCommand, FlowService, Term, term};
use wf_application::commands::queue::{
    Cancellation, ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome, QueueService,
    Reply, ServiceError,
};

use super::TestResult;

/// How long the Flow `slow` takes to read.
pub(crate) const SLOW: Duration = Duration::from_millis(300);

/// The clock a user's end is on, in milliseconds since the epoch.
fn wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

/// A node that answers by script.
pub(crate) struct Scripted {
    users: Users,
    /// The ids `FLOW.GET` was asked for, in order.
    asked: Mutex<Vec<Vec<u8>>>,
    /// Reads running now, and the most that ran at once.
    running: Arc<AtomicUsize>,
    most: AtomicUsize,
    /// The waiting claims' cancellations.
    parked: Mutex<Vec<Cancellation>>,
    /// Whether the Flow `held` is answered yet.
    released: Arc<AtomicBool>,
    ready: AtomicBool,
    leader: AtomicBool,
}

impl Scripted {
    /// A node with no users but `default`, who has no password.
    pub(crate) fn open() -> Arc<Self> {
        Arc::new(Self {
            users: Users::default(),
            asked: Mutex::new(Vec::new()),
            running: Arc::new(AtomicUsize::new(0)),
            most: AtomicUsize::new(0),
            parked: Mutex::new(Vec::new()),
            released: Arc::new(AtomicBool::new(false)),
            ready: AtomicBool::new(true),
            leader: AtomicBool::new(true),
        })
    }

    /// Makes user `name` what `rules` say, changed from what it was.
    pub(crate) fn user(&self, name: &str, rules: &[&str]) -> TestResult {
        let rules = rules
            .iter()
            .map(|rule| parse_rule(rule.as_bytes()))
            .collect::<Result<Vec<_>, _>>()?;
        let mut user = self.users.get(name.as_bytes()).unwrap_or_default();
        user.apply(&rules)?;
        self.users.put(name.as_bytes(), Some(user));
        Ok(())
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst)
    }

    pub(crate) fn is_leader(&self) -> bool {
        self.leader.load(Ordering::SeqCst)
    }

    pub(crate) fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::SeqCst);
    }

    pub(crate) fn set_leader(&self, leader: bool) {
        self.leader.store(leader, Ordering::SeqCst);
    }

    /// Lets the reads of the Flow `held` answer, the ones waiting now and
    /// the ones to come.
    pub(crate) fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
    }

    /// The ids `FLOW.GET` was asked for, in order.
    pub(crate) fn asked(&self) -> Vec<String> {
        let asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
        asked
            .iter()
            .map(|id| String::from_utf8_lossy(id).into_owned())
            .collect()
    }

    /// The most reads that ran at once.
    pub(crate) fn most_at_once(&self) -> usize {
        self.most.load(Ordering::SeqCst)
    }

    /// How many claims wait now or waited, and how many of them were
    /// cancelled.
    pub(crate) fn parked(&self) -> (usize, usize) {
        let parked = self.parked.lock().unwrap_or_else(PoisonError::into_inner);
        let cancelled = parked.iter().filter(|claim| claim.is_cancelled()).count();
        (parked.len(), cancelled)
    }

    /// What `FLOW.GET` answers for `id`.
    fn read(id: &[u8]) -> Result<Term, ServiceError> {
        match id {
            b"missing" => Ok(Term::Nil),
            b"bin" => Ok(Term::Bin(vec![0xff, 0x00, 0xfe])),
            b"big" => Ok(Term::Bin(vec![b'x'; 100_000])),
            b"busy" => Err(ServiceError::Busy),
            b"reroute" => Err(ServiceError::Reroute),
            id => Ok(term::map(vec![
                ("id", Term::Bin(id.to_vec())),
                ("state", Term::text("queued")),
                ("version", Term::Int(3)),
            ])),
        }
    }
}

impl QueueService for Scripted {
    fn create(&self, _request: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }

    /// A waiting claim parks until it is cancelled or ten seconds passed,
    /// and then claims nothing, as the node resumes a cancelled waiter.
    fn claim(&self, request: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
        let (Some(_), Some(cancellation)) = (request.block_ms, request.cancellation) else {
            return reply(Ok(Vec::new()));
        };
        self.parked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(cancellation.clone());
        std::thread::spawn(move || {
            until(|| cancellation.is_cancelled());
            reply(Ok(Vec::new()));
        });
    }

    fn complete(&self, _completions: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }
}

/// Waits until `met` holds, at most ten seconds.
fn until(met: impl Fn() -> bool) {
    let mut naps = 2_000_u32;
    while naps > 0 && !met() {
        std::thread::sleep(Duration::from_millis(5));
        naps = naps.saturating_sub(1);
    }
}

/// Counts a read as running until it is dropped.
struct Reading(Arc<AtomicUsize>);

impl Drop for Reading {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl FlowService for Scripted {
    fn execute(&self, command: FlowCommand, reply: Reply<Term>) {
        let FlowCommand::Get(get) = command else {
            return reply(Ok(Term::text("OK")));
        };
        self.asked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(get.id.clone());
        let now = self
            .running
            .fetch_add(1, Ordering::SeqCst)
            .saturating_add(1);
        self.most.fetch_max(now, Ordering::SeqCst);
        let reading = Reading(Arc::clone(&self.running));
        let slow = get.id == b"slow";
        let held = (get.id == b"held").then(|| Arc::clone(&self.released));
        let answer = move || {
            drop(reading);
            reply(Self::read(&get.id));
        };
        // A read that takes its time answers from a thread of its own:
        // `slow` after a fixed while, `held` once the test lets it.
        if let Some(released) = held {
            std::thread::spawn(move || {
                until(|| released.load(Ordering::SeqCst));
                answer();
            });
        } else if slow {
            std::thread::spawn(move || {
                std::thread::sleep(SLOW);
                answer();
            });
        } else {
            answer();
        }
    }
}

impl AccessService for Scripted {
    fn session(&self) -> Session {
        self.users.open()
    }

    fn current(&self, session: &mut Session) -> bool {
        self.users.current_with_clock(session, wall_ms)
    }

    fn check(&self, session: &Session, command: &str) -> Result<(), Refusal> {
        self.users.check_with_clock(session, command, wall_ms)
    }

    fn user(&self, name: &[u8]) -> Option<User> {
        self.users.get(name)
    }

    fn check_touched(
        &self,
        session: &Session,
        command: &str,
        touched: &dyn Touched,
    ) -> Result<(), Refusal> {
        self.users.check_touched(session, command, touched)
    }

    /// The password thread's answer, with `secret` standing for the hash
    /// of a user who has one. The thread is busy for a sign-in as `held`:
    /// it answers once the test lets the Flow `held` answer.
    fn authenticate(&self, name: &[u8], password: Vec<u8>, reply: Reply<Option<Session>>) {
        if name == b"held" {
            let released = Arc::clone(&self.released);
            std::thread::spawn(move || {
                until(|| released.load(Ordering::SeqCst));
                reply(Ok(None));
            });
            return;
        }
        reply(Ok(match self.users.credential(name, wall_ms()) {
            Credential::Refused => None,
            Credential::Open(session) => Some(session),
            Credential::Hash(_, session) | Credential::Digest(_, session) => {
                (password == b"secret").then_some(session)
            }
        }));
    }

    fn acl(&self, caller: &SignedIn, _args: Vec<Vec<u8>>, reply: Reply<Term>) {
        reply(Ok(Term::Bin(caller.name().to_vec())));
    }
}
