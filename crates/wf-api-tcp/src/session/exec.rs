//! `COMMAND_EXEC` frames (ADR-014 step 9c): a FLOW command sent as text, with
//! its arguments, runs exactly as its typed form would; the reply is the
//! same term. `PING` answers as its own opcode does, and the member role
//! commands as theirs do (ADR-020); other commands are not part of this
//! workflow server.

use wf_application::authorization::keys;
use wf_application::commands::flow::text::{self, Parsed};
use wf_application::commands::flow::{Term, claim};
use wf_application::commands::queue::ServiceError;

use crate::request;

use super::cluster;
use super::connection::ReplyTo;
use super::deadline;
use super::dispatch::{Context, refuse_request};
use super::generic;

/// Where a command's outcome goes: its reply, or its refusal, which keeps
/// its status and, for a query failure, its diagnostic (audit gap G65).
pub(super) type Done = Box<dyn FnOnce(Result<Term, ServiceError>) + Send>;

fn rejected(text: impl Into<String>) -> ServiceError {
    ServiceError::rejected(text.into())
}

/// `FERRICSTORE.CAPABILITIES`: the management map the SDKs'
/// `capabilities()` reads, naming what this node serves (audit gap G73).
fn capabilities(context: &Context) -> Term {
    wf_application::commands::flow::term::map(vec![
        ("acl_management", Term::Bool(true)),
        ("flow_observability", Term::Bool(true)),
        ("health", Term::Bool(context.info.health)),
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

/// The name a text command is checked by (ADR-030): `ACL.<SUBCOMMAND>`
/// where Elixir's categories name it, else the command.
fn checked(upper: &[u8], args: &[Term]) -> String {
    if upper == b"ACL"
        && let Some(Term::Bin(sub)) = args.first()
    {
        let sub = sub.to_ascii_uppercase();
        if ACL_SUBCOMMANDS.contains(&sub.as_slice()) {
            return format!("ACL.{}", String::from_utf8_lossy(&sub));
        }
    }
    String::from_utf8_lossy(upper).into_owned()
}

/// `ACL` with its subcommand and arguments, as the connection's user.
fn acl(context: &Context, args: &[Term], done: Done) {
    let mut texts = Vec::with_capacity(args.len());
    for arg in args {
        let Term::Bin(text) = arg else {
            return done(Err(rejected("ERR ACL arguments must be binaries")));
        };
        texts.push(text.clone());
    }
    context.service.acl(context.session.user(), texts, done);
}

/// Runs one text command from its `{command, args}` map.
pub(super) fn run(context: &Context, payload: &Term, done: Done) {
    if let Err(late) = deadline::check(payload) {
        return done(Err(late.error()));
    }
    let Some(Term::Bin(name)) = payload.get(b"command") else {
        return done(Err(rejected("ERR native field command must be binary")));
    };
    let args = match payload.get(b"args") {
        None | Some(Term::Nil) => &[][..],
        Some(Term::List(args)) => args.as_slice(),
        Some(_) => return done(Err(rejected("ERR native COMMAND_EXEC args must be a list"))),
    };
    let upper = name.to_ascii_uppercase();
    if let Err(refusal) = context.check(&checked(&upper, args)) {
        return done(Err(refusal));
    }
    if upper == b"ACL" {
        return acl(context, args, done);
    }
    // PING answers here as its own opcode does; SDKs send it as text to
    // check a connection (audit gap G61).
    if upper == b"PING" {
        return done(match args {
            [] => Ok(Term::text("PONG")),
            [message] => Ok(message.clone()),
            _ => Err(rejected("ERR wrong number of arguments for 'ping' command")),
        });
    }
    if upper == b"FERRICSTORE.CAPABILITIES" {
        return done(if args.is_empty() {
            Ok(capabilities(context))
        } else {
            Err(rejected(
                "ERR wrong number of arguments for 'ferricstore.capabilities' command",
            ))
        });
    }
    if cluster::is_cluster(&upper) {
        return cluster::run(context, &upper, args, done);
    }
    if !upper.starts_with(b"FLOW.") {
        return done(Err(rejected(format!(
            "ERR command {} is not supported by this server",
            String::from_utf8_lossy(name)
        ))));
    }
    match text::parse_with_clock(name, args, context.info.client_clock) {
        Ok(Parsed::Command(command)) => {
            let named = String::from_utf8_lossy(&upper);
            match context.check_keys_visit(&named, |emit| keys::visit_flow(&command, emit)) {
                Ok(()) => context.service.execute(command, done),
                Err(refusal) => done(Err(refusal)),
            }
        }
        Ok(Parsed::Claim(typed, map)) => {
            let mut parsed = match claim::parse(typed, &map) {
                Ok(parsed) => parsed,
                Err(error) => return done(Err(error)),
            };
            if let Err(refusal) =
                context.check_keys_visit(typed, |emit| keys::visit_claimed(&parsed.request, emit))
            {
                return done(Err(refusal));
            }
            if parsed.request.block_ms.is_some() {
                parsed.request.cancellation = Some(context.closed.clone());
            }
            let shape = parsed.shape;
            context.service.claim(
                parsed.request,
                Box::new(move |result| done(result.map(|claimed| claim::reply(shape, claimed)))),
            );
        }
        Err(error) => done(Err(error)),
    }
}

/// Runs a `COMMAND_EXEC` frame.
pub(super) fn exec(context: &Context, body: &[u8], reply: ReplyTo) {
    let payload = match request::options("COMMAND_EXEC", body) {
        Ok(payload) => payload,
        Err(error) => return refuse_request(reply, &error),
    };
    exec_payload(context, &payload, reply);
}

/// Runs an already-decoded `COMMAND_EXEC` payload.
pub(super) fn exec_payload(context: &Context, payload: &Term, reply: ReplyTo) {
    if let Err(late) = deadline::check(payload) {
        return late.refuse(reply);
    }
    run(
        context,
        payload,
        Box::new(move |outcome| match outcome {
            Ok(term) => generic::send(reply, &term),
            Err(error) => generic::failed(reply, &error),
        }),
    );
}
