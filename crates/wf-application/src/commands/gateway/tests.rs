//! The gateway over a recording service: a command means the same as text
//! and as its typed option map, and the user's rules come first.

use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};

use crate::authorization::{AccessService, Refusal, Session, SignedIn};
use crate::commands::flow::{FlowCommand, FlowService, Term, term};
use crate::commands::queue::{
    ClaimFlows, ClaimedFlow, Closed, CompleteFlow, CreateFlows, FormatLevels, HeldBack,
    ItemOutcome, MemberRole, QueueService, Reply, Route, ServiceError,
};

use super::{Caller, Done, Members, NoMembers, text, typed};

mod as_text;
mod as_typed;
mod upgrade;

const NOW: i64 = 1_800_000_000_000;

fn now() -> i64 {
    NOW
}

/// What the service was asked.
#[derive(Default)]
struct Seen {
    checked: Vec<String>,
    executed: Vec<FlowCommand>,
    claimed: Vec<ClaimFlows>,
    acl: Vec<(Vec<u8>, Vec<Vec<u8>>)>,
    roles: Vec<(u64, MemberRole)>,
    raised: usize,
}

/// A node that records what it is asked and answers `OK`.
#[derive(Default)]
struct Recorder {
    seen: Mutex<Seen>,
    /// The command the user may not run.
    denied: Option<&'static str>,
    /// The newest format level member 2 reads; `None` while it is silent.
    second: Option<u16>,
    /// Where the group is led.
    route: Option<Route>,
}

impl Recorder {
    fn seen(&self) -> std::sync::MutexGuard<'_, Seen> {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Member 1 reads up to level 3, and the group writes the first.
    fn levels(&self) -> FormatLevels {
        FormatLevels {
            active: 1,
            newest: [(1, Some(3)), (2, self.second)].into(),
        }
    }
}

impl QueueService for Recorder {
    fn create(&self, _request: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }

    fn claim(&self, request: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
        self.seen().claimed.push(request);
        reply(Ok(Vec::new()));
    }

    fn complete(&self, _completions: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }

    fn role(&self) -> MemberRole {
        MemberRole::Voter
    }

    fn change_role(&self, member: u64, role: MemberRole, reply: Reply<()>) {
        self.seen().roles.push((member, role));
        reply(Ok(()));
    }

    fn route(&self) -> Option<Route> {
        self.route
    }

    fn format_levels(&self, reply: Reply<FormatLevels>) {
        reply(Ok(self.levels()));
    }

    fn finalize_upgrade(&self, reply: Reply<Result<u16, HeldBack>>) {
        self.seen().raised += 1;
        reply(if self.route.is_some_and(|route| route.leader == Some(1)) {
            Ok(self.levels().target())
        } else {
            Err(ServiceError::Reroute)
        });
    }
}

impl FlowService for Recorder {
    fn execute(&self, command: FlowCommand, reply: Reply<Term>) {
        self.seen().executed.push(command);
        reply(Ok(Term::text("OK")));
    }
}

impl AccessService for Recorder {
    fn check(&self, _session: &Session, command: &str) -> Result<(), Refusal> {
        self.seen().checked.push(command.to_owned());
        if self.denied == Some(command) {
            return Err(Refusal::NoPerm(format!("NOPERM no {command}")));
        }
        Ok(())
    }

    fn acl(&self, caller: &SignedIn, args: Vec<Vec<u8>>, reply: Reply<Term>) {
        self.seen().acl.push((caller.name().to_vec(), args));
        reply(Ok(Term::text("acl")));
    }
}

/// A group of two members.
struct Pair;

impl Members for Pair {
    fn id(&self, name: &[u8]) -> Option<u64> {
        match name {
            b"ferricstore2-1" => Some(1),
            b"ferricstore2-2" => Some(2),
            _ => None,
        }
    }

    fn names(&self) -> Vec<String> {
        vec!["ferricstore2-1".to_owned(), "ferricstore2-2".to_owned()]
    }
}

struct Scene {
    node: Arc<Recorder>,
    session: Session,
    closed: Closed,
    client_clock: bool,
    grouped: bool,
}

impl Scene {
    fn new() -> Self {
        Self::over(Recorder::default())
    }

    fn over(node: Recorder) -> Self {
        Self {
            node: Arc::new(node),
            session: Session::default(),
            closed: Closed::new(),
            client_clock: false,
            grouped: false,
        }
    }

    fn outcome(&self, run: impl FnOnce(&Caller<'_>, Done)) -> Result<Term, ServiceError> {
        let members: &dyn Members = if self.grouped { &Pair } else { &NoMembers };
        let caller = Caller {
            service: &*self.node,
            session: &self.session,
            members,
            health: true,
            client_clock: self.client_clock,
            closed: &self.closed,
            now_ms: now,
        };
        let (sender, receiver) = mpsc::channel();
        run(
            &caller,
            Box::new(move |outcome| {
                let _sent = sender.send(outcome);
            }),
        );
        receiver
            .try_recv()
            .unwrap_or(Err(ServiceError::Unavailable))
    }

    fn text(&self, name: &str, args: &[Term]) -> Result<Term, ServiceError> {
        self.outcome(|caller, done| text(caller, name.as_bytes(), args, done))
    }

    fn typed(&self, name: &str, options: Vec<(&str, Term)>) -> Result<Term, ServiceError> {
        self.outcome(|caller, done| typed(caller, name, term::map(options), done))
    }
}

fn words(values: &[&str]) -> Vec<Term> {
    values.iter().map(|value| Term::text(value)).collect()
}

fn refusal(outcome: Result<Term, ServiceError>) -> String {
    outcome.map_or_else(
        |error| error.to_string(),
        |term| format!("answered {term:?}"),
    )
}
