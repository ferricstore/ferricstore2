//! `AUTH` on a connection (ADR-030), as Elixir's native server answers it:
//! by opcode (a map of `username`, `default` when absent, and `password`)
//! or as text (`AUTH password` or `AUTH username password`). The reader
//! waits for the password thread's answer before the next frame, so the
//! commands sent after `AUTH` see its outcome. Attempts are limited per
//! client address and user (Elixir's `AuthRateLimiter`: 10 a minute), a
//! success clearing them; and frames are capped at 64 KiB until the
//! connection authenticates.

use std::time::Instant;

pub(super) use wf_application::authorization::attempts::{Limiter, PROTECTED, protected_refuses};
use wf_application::commands::flow::Term;
use wf_application::commands::queue::ServiceError;

use crate::frame::{FLAG_COMPRESSED, FLAG_MORE_CHUNKS, Header, Opcode};
use crate::request;

use super::connection::ReplyTo;
use super::dispatch::Context;
use super::generic;

/// The largest frame before authentication, as Elixir's
/// `native_unauthenticated_max_frame_bytes`.
pub(super) const UNAUTHENTICATED_MAX_FRAME_BYTES: usize = 64 * 1024;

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

/// Answers an `AUTH`: the password thread checks the password, and the
/// connection takes the user's session once it matches; a failed `AUTH`
/// leaves the session as it was.
pub(super) async fn authenticate(
    context: &mut Context,
    credentials: Result<Credentials, ServiceError>,
    reply: ReplyTo,
) {
    let (user, password) = match credentials {
        Ok(credentials) => credentials,
        Err(error) => return generic::failed(reply, &error),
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
            return generic::failed(reply, &ServiceError::NoAuth(text));
        }
    };
    let (sender, answer) = tokio::sync::oneshot::channel();
    context.service.authenticate(
        &user,
        password,
        Box::new(move |checked| {
            // The connection may have closed meanwhile.
            let _sent = sender.send(checked);
        }),
    );
    match answer.await {
        Ok(Ok(Some(session))) => {
            context.limiter.success(attempt);
            context.session = session;
            generic::send(reply, &Term::text("OK"));
        }
        Ok(Ok(None)) => {
            tracing::debug!(
                "sign-in as {:?} from {} failed",
                String::from_utf8_lossy(&user),
                context.peer
            );
            generic::failed(reply, &ServiceError::NoAuth(WRONGPASS.to_owned()));
        }
        // The node did not check it: it said nothing about the password,
        // so it is no attempt.
        Ok(Err(error)) => {
            context.limiter.undo(attempt);
            generic::failed(reply, &error);
        }
        Err(_) => {
            context.limiter.undo(attempt);
            generic::failed(reply, &ServiceError::Unavailable);
        }
    }
}
