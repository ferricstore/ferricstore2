//! Key-value commands (ADR-036): a native opcode's typed-map body, or a
//! compact one for `MGET` and `MSET`, and `COMMAND_EXEC` text. Each runs
//! as one key-value command once the user's key patterns allow what it
//! does with its keys.

use wf_application::commands::flow::Term;
use wf_application::commands::kv::{self, KvCommand};
use wf_application::commands::queue::ServiceError;

use crate::frame::FLAG_CUSTOM_PAYLOAD;
use crate::request;

use super::connection::ReplyTo;
use super::dispatch::{Context, refuse_request};
use super::exec::Done;
use super::generic;

fn run(context: &Context, parsed: Result<KvCommand, ServiceError>, done: Done) {
    let command = match parsed {
        Ok(command) => command,
        Err(error) => return done(Err(error)),
    };
    match context.check_kv(&command) {
        Ok(()) => context.service.kv(command, done),
        Err(refusal) => done(Err(refusal)),
    }
}

/// Runs native command `name` with its payload map.
pub(super) fn native(context: &Context, name: &str, payload: Term, done: Done) {
    match context.admit(payload) {
        Ok(payload) => run(context, kv::native::parse(name, &payload), done),
        Err(late) => done(Err(late.error())),
    }
}

/// Runs text command `upper` with its arguments.
pub(super) fn text(context: &Context, upper: &str, args: &[Term], done: Done) {
    run(context, kv::text::parse(upper, args), done);
}

/// Runs a native key-value frame.
pub(super) fn frame(context: &Context, name: &str, flags: u8, body: &[u8], reply: ReplyTo) {
    let decoded = if flags & FLAG_CUSTOM_PAYLOAD == 0 {
        request::options(name, body)
    } else {
        request::compact_kv(name, body)
    };
    match decoded {
        Ok(payload) => native(
            context,
            name,
            payload,
            Box::new(move |outcome| match outcome {
                Ok(term) => generic::send(reply, &term),
                Err(error) => generic::failed(reply, &error),
            }),
        ),
        Err(error) => refuse_request(reply, &error),
    }
}
