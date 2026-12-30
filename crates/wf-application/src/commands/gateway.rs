//! The stateless command gateway (ADR-038): one command run for a signed-in
//! caller, with its outcome as a term, for every transport. The native
//! port's `COMMAND_EXEC` and the HTTP adapter's batches run through it, so a
//! command means the same on both.
//!
//! [`text()`] runs a command sent as its name and arguments, exactly as its
//! typed form would run (ADR-014 step 9c): `PING` answers as its own opcode
//! does, the member role commands as theirs do (ADR-020), `ACL` and
//! `FERRICSTORE.CAPABILITIES` as the SDKs read them, and any command that
//! is not a Flow command is not part of this workflow server. [`typed`]
//! runs a command from its typed option map, as its opcode's frame carries
//! it. The clock stays with the transport: a deadline is checked against
//! the time [`Caller::now_ms`] gives.

mod cluster;
pub mod deadline;
pub mod failure;
#[cfg(test)]
mod tests;

use crate::authorization::touched::Touched;
use crate::authorization::{Refusal, Session};
use crate::commands::flow::text::{self, Parsed};
use crate::commands::flow::{self, FlowCommand, NodeService, Term, claim, term};
use crate::commands::queue::{Closed, ServiceError};

/// Where a command's outcome goes: its reply, or its refusal, which keeps
/// its status and, for a query failure, its diagnostic.
pub type Done = Box<dyn FnOnce(Result<Term, ServiceError>) + Send>;

/// The members a member role command may name (ADR-020), as the slot table
/// names them.
pub trait Members {
    /// The id of the member named `name`.
    fn id(&self, name: &[u8]) -> Option<u64>;

    /// Every member's name, in id order; none when the node is in no group.
    fn names(&self) -> Vec<String>;
}

/// A node in no group.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoMembers;

impl Members for NoMembers {
    fn id(&self, _name: &[u8]) -> Option<u64> {
        None
    }

    fn names(&self) -> Vec<String> {
        Vec::new()
    }
}

/// Who runs a command and what the node tells it.
#[derive(Clone, Copy)]
pub struct Caller<'a> {
    /// The node.
    pub service: &'a dyn NodeService,
    /// The caller's user (ADR-030).
    pub session: &'a Session,
    /// The group's members, for the member role commands.
    pub members: &'a dyn Members,
    /// Whether the node serves a health port, as `FERRICSTORE.CAPABILITIES`
    /// tells.
    pub health: bool,
    /// Whether a command's `now_ms` reaches the node (ADR-015): off in
    /// production.
    pub client_clock: bool,
    /// Ends the caller's waiting claims: set once the caller is gone.
    pub closed: &'a Closed,
    /// The server's clock in milliseconds since the epoch, read only when a
    /// command carries a deadline.
    pub now_ms: fn() -> i64,
}

/// A refused check as the reply words it.
#[must_use]
pub fn refused(refusal: Refusal) -> ServiceError {
    match refusal {
        Refusal::NoAuth => ServiceError::NoAuth("NOAUTH Authentication required.".to_owned()),
        Refusal::NoPerm(text) => ServiceError::NoPerm(text),
    }
}

impl Caller<'_> {
    /// Whether the caller's user may run `command` (ADR-030).
    ///
    /// # Errors
    /// `NOAUTH` before authentication when the caller had to authenticate;
    /// `NOPERM` for a command outside the user's rules.
    pub fn check(&self, command: &str) -> Result<(), ServiceError> {
        self.service.check(self.session, command).map_err(refused)
    }

    /// Whether the caller's user may run `command` on what it `touched`
    /// (ADR-030 step 3, ADR-062).
    ///
    /// # Errors
    /// `NOPERM` for a key or a type outside the user's rules.
    pub fn check_touched(&self, command: &str, touched: &dyn Touched) -> Result<(), ServiceError> {
        self.service
            .check_touched(self.session, command, touched)
            .map_err(refused)
    }

    /// As [`Self::check_touched`], for a Flow command about to run (ADR-062).
    ///
    /// # Errors
    /// `NOPERM` for a key or a type outside the user's rules.
    pub fn check_flow(&self, name: &str, command: &mut FlowCommand) -> Result<(), ServiceError> {
        self.service
            .check_flow(self.session, name, command)
            .map_err(refused)
    }

    /// A command's options as the node may read them: refused once their
    /// `deadline_ms` passed, and without it; without the client's `now_ms`
    /// unless the server trusts client clocks (ADR-015).
    fn admit(&self, options: Term) -> Result<Term, ServiceError> {
        let mut options = deadline::admit(options, self.now_ms).map_err(deadline::Late::error)?;
        if !self.client_clock {
            flow::strip_client_time(&mut options);
        }
        Ok(options)
    }
}

fn rejected(text: impl Into<String>) -> ServiceError {
    ServiceError::rejected(text.into())
}

/// `FERRICSTORE.CAPABILITIES`: the management map the SDKs'
/// `capabilities()` reads, naming what this node serves.
fn capabilities(caller: &Caller<'_>) -> Term {
    term::map(vec![
        ("acl_management", Term::Bool(true)),
        ("flow_observability", Term::Bool(true)),
        ("health", Term::Bool(caller.health)),
        ("namespace_management", Term::Bool(false)),
        ("quota_management", Term::Bool(false)),
        ("sdk", Term::Bool(true)),
        ("telemetry", Term::Bool(false)),
    ])
}

/// The `ACL` subcommands Elixir's categories name on their own.
const ACL_SUBCOMMANDS: [&[u8]; 9] = [
    b"CAT", b"DELUSER", b"GETUSER", b"LIST", b"LOAD", b"LOG", b"SAVE", b"SETUSER", b"WHOAMI",
];

/// The subcommands of temporary logins, one right for all (ADR-062). Who has
/// it may `RENEW` too, and a login may renew itself, so that one is checked
/// by its own name.
const LOGIN_SUBCOMMANDS: [&[u8]; 3] = [b"ISSUE", b"ISSUED", b"REVOKE"];

/// The name a text command is checked by (ADR-030): `ACL.<SUBCOMMAND>`
/// where Elixir's categories name it, else the command.
fn checked(upper: &[u8], args: &[Term]) -> String {
    if upper == b"ACL"
        && let Some(Term::Bin(sub)) = args.first()
    {
        let sub = sub.to_ascii_uppercase();
        if ACL_SUBCOMMANDS.contains(&sub.as_slice()) || sub == b"RENEW" {
            return format!("ACL.{}", String::from_utf8_lossy(&sub));
        }
        if LOGIN_SUBCOMMANDS.contains(&sub.as_slice()) {
            return "ACL.ISSUE".to_owned();
        }
    }
    String::from_utf8_lossy(upper).into_owned()
}

/// `ACL` with its subcommand and arguments, as the caller's user. A whole
/// number, as an SDK's caller writes a `TTL`, is read as its digits.
fn acl(caller: &Caller<'_>, args: &[Term], done: Done) {
    let mut texts = Vec::with_capacity(args.len());
    for arg in args {
        texts.push(match arg {
            Term::Bin(text) => text.clone(),
            Term::Int(number) => number.to_string().into_bytes(),
            _ => {
                return done(Err(rejected(
                    "ERR ACL arguments must be words or whole numbers",
                )));
            }
        });
    }
    caller.service.acl(&caller.session.signed_in(), texts, done);
}

/// What to send for the Elixir server's telemetry queries, which the SDKs'
/// deprecated `flowQuery` and `flowHistory` still ask for.
fn instead(name: &[u8], args: &[Term]) -> &'static str {
    let asked = |expected: &[u8]| matches!(args.first(), Some(Term::Bin(sub)) if sub.eq_ignore_ascii_case(expected));
    if name != b"FERRICSTORE.TELEMETRY" {
        ""
    } else if asked(b"FLOW_QUERY") {
        "; use FLOW.QUERY"
    } else if asked(b"FLOW_HISTORY") {
        "; use FLOW.HISTORY"
    } else {
        ""
    }
}

/// `PING` as text: its one argument, or `PONG`.
fn ping(args: &[Term]) -> Result<Term, ServiceError> {
    match args {
        [] => Ok(Term::text("PONG")),
        [message] => Ok(message.clone()),
        _ => Err(rejected("ERR wrong number of arguments for 'ping' command")),
    }
}

/// Runs a claim read from its option map, waiting when it asks to.
fn run_claim(caller: &Caller<'_>, name: &str, options: &Term, done: Done) {
    let mut parsed = match claim::parse(name, options) {
        Ok(parsed) => parsed,
        Err(error) => return done(Err(error)),
    };
    if let Err(refusal) = caller.check_touched(name, &parsed.request) {
        return done(Err(refusal));
    }
    if parsed.request.block_ms.is_some() {
        parsed.request.cancellation = Some(caller.closed.of(caller.session, caller.now_ms));
    }
    let shape = parsed.shape;
    caller.service.claim(
        parsed.request,
        Box::new(move |result| done(result.map(|claimed| claim::reply(shape, claimed)))),
    );
}

/// Runs one command sent as text: `name` and its `args`.
pub fn text(caller: &Caller<'_>, name: &[u8], args: &[Term], done: Done) {
    let upper = name.to_ascii_uppercase();
    if let Err(refusal) = caller.check(&checked(&upper, args)) {
        return done(Err(refusal));
    }
    if upper == b"ACL" {
        return acl(caller, args, done);
    }
    // PING answers here as its own opcode does; SDKs send it as text to
    // check a connection.
    if upper == b"PING" {
        return done(ping(args));
    }
    if upper == b"FERRICSTORE.CAPABILITIES" {
        return done(if args.is_empty() {
            Ok(capabilities(caller))
        } else {
            Err(rejected(
                "ERR wrong number of arguments for 'ferricstore.capabilities' command",
            ))
        });
    }
    if cluster::is_cluster(&upper) {
        return cluster::run(caller, &upper, args, done);
    }
    if !upper.starts_with(b"FLOW.") {
        return done(Err(rejected(format!(
            "ERR command {} is not supported by this server{}",
            String::from_utf8_lossy(name),
            instead(&upper, args)
        ))));
    }
    match text::parse_with_clock(name, args, caller.client_clock) {
        Ok(Parsed::Command(mut command)) => {
            let named = String::from_utf8_lossy(&upper);
            match caller.check_flow(&named, &mut command) {
                Ok(()) => caller.service.execute(command, done),
                Err(refusal) => done(Err(refusal)),
            }
        }
        Ok(Parsed::Claim(typed, map)) => run_claim(caller, typed, &map, done),
        Err(error) => done(Err(error)),
    }
}

/// The `args` list of a `COMMAND_EXEC` or member role option map.
fn listed<'a>(options: &'a Term, command: &str) -> Result<&'a [Term], ServiceError> {
    match options.get(b"args") {
        None | Some(Term::Nil) => Ok(&[]),
        Some(Term::List(args)) => Ok(args.as_slice()),
        Some(_) => Err(rejected(format!(
            "ERR native {command} args must be a list"
        ))),
    }
}

/// Runs `COMMAND_EXEC`'s option map: a `command` and its `args`, as text.
fn exec(caller: &Caller<'_>, options: &Term, done: Done) {
    let Some(Term::Bin(name)) = options.get(b"command") else {
        return done(Err(rejected("ERR native field command must be binary")));
    };
    match listed(options, "COMMAND_EXEC") {
        Ok(args) => text(caller, name, args, done),
        Err(error) => done(Err(error)),
    }
}

/// Runs a Flow command from its typed option map.
fn run_flow(caller: &Caller<'_>, name: &str, options: &Term, done: Done) {
    let mut command = match flow::parse(name, options) {
        Ok(command) => command,
        Err(error) => return done(Err(error)),
    };
    match caller.check_flow(name, &mut command) {
        Ok(()) => caller.service.execute(command, done),
        Err(refusal) => done(Err(refusal)),
    }
}

/// Whether `name` has a compact frame only (ADR-036, ADR-037), so no typed
/// option map runs it.
fn compact_only(name: &str) -> bool {
    matches!(
        name,
        "FLOW.COMPLETE_AND_CLAIM"
            | "FLOW.PUSH.SUBSCRIBE"
            | "FLOW.PUSH.CREDIT"
            | "FLOW.PUSH.UNSUBSCRIBE"
    )
}

/// Runs command `name`, in upper case as the operation table names it
/// (`wf_wire::operation`), from the typed option map its opcode's frame
/// carries: `COMMAND_EXEC`'s `command` and `args`, `PING`'s `message`, a
/// member role command's `args`, or a Flow command's options.
pub fn typed(caller: &Caller<'_>, name: &str, options: Term, done: Done) {
    if name == "COMMAND_EXEC" {
        return match deadline::check(&options, caller.now_ms) {
            Ok(()) => exec(caller, &options, done),
            Err(late) => done(Err(late.error())),
        };
    }
    if let Err(refusal) = caller.check(name) {
        return done(Err(refusal));
    }
    if name == "PING" {
        let message = options.get(b"message").cloned();
        return done(Ok(message.unwrap_or_else(|| Term::text("PONG"))));
    }
    if compact_only(name) {
        return done(Err(rejected(format!(
            "ERR {name} takes a compact native frame only"
        ))));
    }
    let options = match caller.admit(options) {
        Ok(options) => options,
        Err(late) => return done(Err(late)),
    };
    if cluster::is_cluster(name.as_bytes()) {
        return match listed(&options, name) {
            Ok(args) => cluster::run(caller, name.as_bytes(), args, done),
            Err(error) => done(Err(error)),
        };
    }
    if matches!(name, "FLOW.CLAIM_DUE" | "FLOW.RECLAIM") {
        return run_claim(caller, name, &options, done);
    }
    if !name.starts_with("FLOW.") {
        return done(Err(rejected(format!(
            "ERR command {name} is not supported by this server"
        ))));
    }
    run_flow(caller, name, &options, done);
}
