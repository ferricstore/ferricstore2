//! `AUTH` on a connection (ADR-030), as Elixir's native server answers it:
//! by opcode (a map of `username`, `default` when absent, and `password`)
//! or as text (`AUTH password` or `AUTH username password`). The reader
//! waits for the password thread's answer before the next frame, so the
//! commands sent after `AUTH` see its outcome. Attempts are limited per
//! client address and user (Elixir's `AuthRateLimiter`: 10 a minute), a
//! success clearing them; and frames are capped at 64 KiB until the
//! connection authenticates.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use wf_application::commands::flow::Term;
use wf_application::commands::queue::ServiceError;

use crate::frame::{FLAG_COMPRESSED, FLAG_MORE_CHUNKS, Header, Opcode};
use crate::request;

use super::connection::ReplyTo;
use super::dispatch::Context;
use super::generic;

#[cfg(test)]
mod tests;

/// Attempts a client address may make for one user in a window.
const MAX_ATTEMPTS: u32 = 10;
/// The window attempts count in.
const WINDOW: Duration = Duration::from_secs(60);
/// Addresses and users kept; past it, ended windows are forgotten.
const MAX_ENTRIES: usize = 10_000;
/// The largest frame before authentication, as Elixir's
/// `native_unauthenticated_max_frame_bytes`.
pub(super) const UNAUTHENTICATED_MAX_FRAME_BYTES: usize = 64 * 1024;

const WRONGPASS: &str = "WRONGPASS invalid username-password pair or user is disabled.";

/// A username and a password.
type Credentials = (Vec<u8>, Vec<u8>);
/// Attempts grouped by client address and username so lookups and clears
/// borrow `&[u8]` without allocating `Vec<u8>`.
#[derive(Debug, Default)]
struct Attempts {
    by_peer: HashMap<IpAddr, HashMap<Vec<u8>, (u32, Instant)>>,
    entries: usize,
}

impl Attempts {
    fn prune(&mut self, now: Instant) {
        self.by_peer.retain(|_, by_user| {
            by_user.retain(|_, (_, since)| now.saturating_duration_since(*since) < WINDOW);
            !by_user.is_empty()
        });
        self.entries = self.by_peer.values().map(HashMap::len).sum();
    }
}

/// Authentication attempts by client address and user.
#[derive(Debug, Default)]
pub(super) struct Limiter {
    attempts: Mutex<Attempts>,
}

impl Limiter {
    /// Counts an attempt; the milliseconds to wait when there were too
    /// many.
    fn permit(&self, peer: IpAddr, user: &[u8]) -> Result<(), u64> {
        let now = Instant::now();
        let mut attempts = self.attempts.lock().unwrap_or_else(PoisonError::into_inner);
        if attempts.entries >= MAX_ENTRIES {
            attempts.prune(now);
        }
        let by_user = attempts.by_peer.entry(peer).or_default();
        if let Some((count, since)) = by_user.get_mut(user) {
            if now.saturating_duration_since(*since) >= WINDOW {
                (*count, *since) = (0, now);
            }
            if *count >= MAX_ATTEMPTS {
                let left = WINDOW.saturating_sub(now.saturating_duration_since(*since));
                return Err(u64::try_from(left.as_millis()).unwrap_or(u64::MAX));
            }
            *count = count.saturating_add(1);
            return Ok(());
        }
        by_user.insert(user.to_vec(), (1, now));
        attempts.entries = attempts.entries.saturating_add(1);
        Ok(())
    }

    /// Clears the attempts of a client address and user that succeeded.
    fn success(&self, peer: IpAddr, user: &[u8]) {
        let mut guard = self.attempts.lock().unwrap_or_else(PoisonError::into_inner);
        let attempts = &mut *guard;
        let empty = if let Some(by_user) = attempts.by_peer.get_mut(&peer) {
            if by_user.remove(user).is_some() {
                attempts.entries = attempts.entries.saturating_sub(1);
            }
            by_user.is_empty()
        } else {
            false
        };
        if empty {
            attempts.by_peer.remove(&peer);
        }
    }
}

/// What protected mode tells a client it turns away, in Elixir's words.
pub(super) const PROTECTED: &str = "DENIED FerricStore is running in protected mode because \
     protected mode is enabled and no password is configured for the default user. Connections \
     are only accepted from localhost.";

/// Whether protected mode turns `peer` away: it is on, the client is on
/// another host, and no enabled user has a password (`auth_required` as
/// the connection opened; Elixir's `check_protected_mode`).
pub(super) fn protected_refuses(protected: bool, peer: IpAddr, auth_required: bool) -> bool {
    protected && !peer.to_canonical().is_loopback() && !auth_required
}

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
    if let Err(wait) = context.limiter.permit(context.peer, &user) {
        tracing::debug!(
            "sign-in as {:?} from {} refused: too many attempts",
            String::from_utf8_lossy(&user),
            context.peer
        );
        let text = format!("ERR too many authentication attempts; retry after {wait} ms");
        return generic::failed(reply, &ServiceError::NoAuth(text));
    }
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
            context.limiter.success(context.peer, &user);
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
        Ok(Err(error)) => generic::failed(reply, &error),
        Err(_) => generic::failed(reply, &ServiceError::Unavailable),
    }
}
