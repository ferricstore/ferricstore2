//! `COMMAND_EXEC` frames (ADR-014 step 9c): a FLOW command sent as text, with
//! its arguments, runs exactly as its typed form would; the reply is the
//! same term. The command runs through the gateway every transport shares
//! (`wf_application::commands::gateway`, ADR-038); this module reads the
//! frame and its deadline and sends the reply.

use wf_application::commands::flow::Term;
use wf_application::commands::gateway;
use wf_application::commands::queue::ServiceError;

use crate::request;

use super::connection::ReplyTo;
use super::deadline;
use super::dispatch::{Context, refuse_request};
use super::generic;

/// Where a command's outcome goes: its reply, or its refusal, which keeps
/// its status and, for a query failure, its diagnostic (audit gap G65).
pub(super) use gateway::Done;

fn rejected(text: &str) -> ServiceError {
    ServiceError::rejected(text.to_owned())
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
    gateway::text(&context.caller(), name, args, done);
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
        return deadline::refuse(late, reply);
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
