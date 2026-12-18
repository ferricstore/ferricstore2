//! A request's `deadline_ms` (audit gap G62), as Elixir's `check_deadline`:
//! a time on the server's clock after which the request must not run. The
//! rule is the gateway's (`wf_application::commands::gateway::deadline`,
//! ADR-038); this module reads the server's clock for it and sends a
//! frame's refusal with Elixir's status and code.

use std::time::{SystemTime, UNIX_EPOCH};

use wf_application::commands::flow::Term;
use wf_application::commands::gateway::deadline as rule;

use crate::response::{self, STATUS_BAD_REQUEST, STATUS_ERROR};

use super::connection::ReplyTo;

pub(super) use rule::Late;

/// Sends the refusal of a frame sent on its own, with Elixir's status and
/// code.
pub(super) fn refuse(late: Late, reply: ReplyTo) {
    let status = match late {
        Late::Exceeded => STATUS_ERROR,
        Late::Invalid => STATUS_BAD_REQUEST,
    };
    reply.send_with(0, |out| {
        response::refusal_into(status, late.code(), late.message(), out)
    });
}

/// Checks the deadline `args` carry, if any, without reading the system clock
/// unless a positive `deadline_ms` is present.
pub(super) fn check(args: &Term) -> Result<(), Late> {
    rule::check(args, now_ms)
}

/// Checks the deadline `args` carry and takes it off them.
pub(super) fn admit(args: Term) -> Result<Term, Late> {
    rule::admit(args, now_ms)
}

/// The server's clock, in milliseconds since the epoch.
pub(super) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|since| i64::try_from(since.as_millis()).ok())
        .unwrap_or(i64::MAX)
}
