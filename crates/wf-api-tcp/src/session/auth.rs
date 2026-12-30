//! `AUTH` on a connection (ADR-030), as Elixir's native server answers it:
//! by opcode (a map of `username`, `default` when absent, and `password`)
//! or as text (`AUTH password` or `AUTH username password`). The reader
//! waits for the password thread's answer before the next frame, so the
//! commands sent after `AUTH` see its outcome. Attempts are limited per
//! client address and user (Elixir's `AuthRateLimiter`: 10 a minute), a
//! success clearing them; and frames are capped at 64 KiB until the
//! connection authenticates.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};
use std::time::Instant;

use tokio::sync::oneshot;
use wf_application::authorization::Session;
use wf_application::authorization::attempts::Attempt;
pub(super) use wf_application::authorization::attempts::{Limiter, PROTECTED, protected_refuses};
use wf_application::commands::flow::Term;
use wf_application::commands::queue::ServiceError;

use crate::frame::{FLAG_COMPRESSED, FLAG_MORE_CHUNKS, Header, Opcode};
use crate::request;

use super::connection::ReplyTo;
use super::dispatch::Context;
use super::generic;

#[cfg(test)]
mod tests;

/// The largest frame before authentication, as Elixir's
/// `native_unauthenticated_max_frame_bytes`.
pub(super) const UNAUTHENTICATED_MAX_FRAME_BYTES: usize = 64 * 1024;

/// Why another user's push subscriptions end.
const ANOTHER_USER: &str = "NOAUTH the connection signed in as another user";
const WRONGPASS: &str = "WRONGPASS invalid username-password pair or user is disabled.";

/// A username and a password.
type Credentials = (Vec<u8>, Vec<u8>);

/// Result of inspecting an `AUTH` or `COMMAND_EXEC` frame so non-`AUTH`
/// `COMMAND_EXEC` frames are not decoded twice.
pub(super) enum Inspected {
    Auth(Result<Credentials, ServiceError>),
    Exec(Term),
    Other,
}

/// Inspects an `AUTH` or `COMMAND_EXEC` frame, returning credentials for
/// `AUTH`, the already-decoded payload for any other `COMMAND_EXEC` (when its
/// flags are supported), or [`Inspected::Other`] to fall back to normal
/// dispatch.
pub(super) fn inspect(header: &Header, body: &[u8]) -> Inspected {
    if header.opcode == Opcode::Auth.code() {
        return Inspected::Auth(parse_auth_opcode(body));
    }
    if header.opcode != Opcode::CommandExec.code() {
        return Inspected::Other;
    }
    let Ok(payload) = request::options("COMMAND_EXEC", body) else {
        return Inspected::Other;
    };
    if let Some(Term::Bin(name)) = payload.get(b"command")
        && name.eq_ignore_ascii_case(b"AUTH")
    {
        return Inspected::Auth(parse_auth_exec(&payload));
    }
    if header.flags & (FLAG_COMPRESSED | FLAG_MORE_CHUNKS) != 0 {
        return Inspected::Other;
    }
    Inspected::Exec(payload)
}

fn parse_auth_opcode(body: &[u8]) -> Result<Credentials, ServiceError> {
    let bad = |text: &str| Err(ServiceError::NoAuth(text.to_owned()));
    let Ok(payload) = request::options("AUTH", body) else {
        return bad("ERR native AUTH requires username/password binaries");
    };
    let user = match payload.get(b"username") {
        None => b"default".to_vec(),
        Some(Term::Bin(user)) => user.clone(),
        Some(_) => return bad("ERR native AUTH requires username/password binaries"),
    };
    match payload.get(b"password") {
        Some(Term::Bin(password)) => Ok((user, password.clone())),
        _ => bad("ERR native AUTH requires username/password binaries"),
    }
}

fn parse_auth_exec(payload: &Term) -> Result<Credentials, ServiceError> {
    let bad = |text: &str| Err(ServiceError::NoAuth(text.to_owned()));
    match payload.get(b"args") {
        Some(Term::List(args)) => match args.as_slice() {
            [Term::Bin(password)] => Ok((b"default".to_vec(), password.clone())),
            [Term::Bin(user), Term::Bin(password)] => Ok((user.clone(), password.clone())),
            _ => bad("ERR wrong number of arguments for 'auth' command"),
        },
        _ => bad("ERR wrong number of arguments for 'auth' command"),
    }
}

/// What the password thread says of a password: the user's session when it
/// matches.
type Checked = Result<Option<Session>, ServiceError>;

/// An `AUTH` the password thread is checking.
pub(super) struct Checking {
    user: Vec<u8>,
    attempt: Attempt,
    answer: oneshot::Receiver<Checked>,
    reply: ReplyTo,
}

impl Checking {
    /// The password thread's answer, once it has one; `None` when it went
    /// without answering.
    pub(super) fn poll(&mut self, cx: &mut TaskContext<'_>) -> Poll<Option<Checked>> {
        Pin::new(&mut self.answer).poll(cx).map(Result::ok)
    }
}

/// Starts an `AUTH`: the password thread checks the password. `None` when
/// it was answered at once, its credentials unreadable or its client over
/// the attempts it may make.
pub(super) fn begin(
    context: &Context,
    credentials: Result<Credentials, ServiceError>,
    reply: ReplyTo,
) -> Option<Checking> {
    let (user, password) = match credentials {
        Ok(credentials) => credentials,
        Err(error) => {
            generic::failed(reply, &error);
            return None;
        }
    };
    let attempt = match context.limiter.permit(context.peer, &user, Instant::now()) {
        Ok(attempt) => attempt,
        Err(wait) => {
            tracing::debug!(
                "sign-in as {:?} from {} refused: too many attempts",
                String::from_utf8_lossy(&user),
                context.peer
            );
            let text = format!("ERR too many authentication attempts; retry after {wait} ms");
            generic::failed(reply, &ServiceError::NoAuth(text));
            return None;
        }
    };
    let (sender, answer) = oneshot::channel();
    context.service.authenticate(
        &user,
        password,
        Box::new(move |checked| {
            // The connection may have closed meanwhile.
            let _sent = sender.send(checked);
        }),
    );
    Some(Checking {
        user,
        attempt,
        answer,
        reply,
    })
}

/// Whether protected mode turns the client away now: no user has a password
/// any more, which one had as the connection opened.
fn turned_away(context: &Context) -> bool {
    let protected = context.info.clients.protected_mode;
    protected && {
        let auth_required = context.service.session().auth_pending();
        protected_refuses(protected, context.peer, auth_required)
    }
}

/// Answers an `AUTH` the password thread checked: the connection takes the
/// user's session once the password matches, which ends the push
/// subscriptions of another user (the same user's go on: each turn checks
/// the session it was opened under); a failed `AUTH` leaves the session and
/// its subscriptions as they were.
pub(super) fn finish(context: &mut Context, checking: Checking, answer: Option<Checked>) {
    let Checking {
        user,
        attempt,
        reply,
        ..
    } = checking;
    match answer {
        Some(Ok(Some(_))) if turned_away(context) => {
            context.limiter.undo(attempt);
            generic::failed(reply, &ServiceError::NoAuth(PROTECTED.to_owned()));
        }
        Some(Ok(Some(session))) => {
            context.limiter.success(attempt);
            if context.session.user() != session.user()
                && let Some(subs) = context.subscriptions.take()
            {
                subs.end_all(&ServiceError::NoAuth(ANOTHER_USER.to_owned()));
            }
            context.session = session;
            generic::send(reply, &Term::text("OK"));
        }
        Some(Ok(None)) => {
            tracing::debug!(
                "sign-in as {:?} from {} failed",
                String::from_utf8_lossy(&user),
                context.peer
            );
            generic::failed(reply, &ServiceError::NoAuth(WRONGPASS.to_owned()));
        }
        // The node did not check it: it said nothing about the password,
        // so it is no attempt.
        Some(Err(error)) => {
            context.limiter.undo(attempt);
            generic::failed(reply, &error);
        }
        None => {
            context.limiter.undo(attempt);
            generic::failed(reply, &ServiceError::Unavailable);
        }
    }
}
