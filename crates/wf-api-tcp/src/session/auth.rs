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

/// Answers an `AUTH` the password thread checked: the connection takes the
/// user's session once the password matches (cancelling any push
/// subscriptions opened under the previous session); a failed `AUTH` leaves
/// the session and its subscriptions as they were.
pub(super) fn finish(context: &mut Context, checking: Checking, answer: Option<Checked>) {
    let Checking {
        user,
        attempt,
        reply,
        ..
    } = checking;
    match answer {
        Some(Ok(Some(session))) => {
            context.limiter.success(attempt);
            if let Some(subs) = context.subscriptions.take() {
                subs.cancel_all();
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::{Arc, Mutex, PoisonError};

    use wf_application::authorization::{AccessService, Session};
    use wf_application::commands::flow::{FlowCommand, FlowService, Term};
    use wf_application::commands::queue::{
        Cancellation, ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome,
        QueueService, Reply,
    };

    use crate::frame::{FLAG_CUSTOM_PAYLOAD, Header, Opcode};

    use super::super::budget::{ConnBudget, Node};
    use super::super::connection::{ReplyTo, outbox};
    use super::super::dispatch::Context;
    use super::super::push;
    use super::super::stop::Stop;
    use super::super::watchers::Watching;
    use super::super::{ClientRules, Connections, InFlight, ServerInfo};
    use super::{Limiter, begin, finish};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    #[derive(Default)]
    struct HeldClaimService {
        cancellation: Mutex<Option<Cancellation>>,
        held_replies: Mutex<Vec<Reply<Vec<ClaimedFlow>>>>,
    }

    impl QueueService for HeldClaimService {
        fn create(&self, _: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
            reply(Ok(Vec::new()));
        }

        fn claim(&self, request: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
            *self
                .cancellation
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = request.cancellation;
            self.held_replies
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(reply);
        }

        fn complete(&self, _: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
            reply(Ok(Vec::new()));
        }
    }

    impl FlowService for HeldClaimService {
        fn execute(&self, _: FlowCommand, reply: Reply<Term>) {
            reply(Ok(Term::Nil));
        }
    }

    impl AccessService for HeldClaimService {}

    fn make_context(service: Arc<HeldClaimService>) -> Context {
        let guards = Connections::default();
        Context {
            service,
            info: Arc::new(ServerInfo {
                node: "test".into(),
                host: "127.0.0.1".into(),
                port: 0,
                shard_count: 1,
                client_clock: false,
                in_flight: InFlight::default(),
                members: BTreeMap::new(),
                connections: guards,
                health: false,
                tls_port: None,
                clients: ClientRules::default(),
            }),
            client_id: 1,
            closed: Cancellation::new(),
            node: Node::new(&guards),
            session: Session::default(),
            peer: IpAddr::V4(Ipv4Addr::LOCALHOST),
            limiter: Arc::new(Limiter::default()),
            stop: Stop::never(),
            subscriptions: None,
            watching: Watching::new(Arc::default()),
            _place: None,
        }
    }

    fn subscribe_body() -> TestResult<Vec<u8>> {
        let mut body = vec![0xA1];
        body.extend_from_slice(&42_u64.to_be_bytes());
        body.extend_from_slice(&1_u32.to_be_bytes());
        body.extend_from_slice(&1_u32.to_be_bytes());
        body.push(0x91);
        for slice in [b"jobs".as_slice(), b"queued", b"worker"] {
            body.extend_from_slice(&u32::try_from(slice.len())?.to_be_bytes());
            body.extend_from_slice(slice);
        }
        body.extend_from_slice(&30_000_i64.to_be_bytes());
        body.extend_from_slice(&1_i64.to_be_bytes());
        body.extend_from_slice(&(-1_i64).to_be_bytes());
        body.push(0);
        body.extend_from_slice(&0_i64.to_be_bytes());
        body.extend_from_slice(&i64::MIN.to_be_bytes());
        body.extend_from_slice(&[1, 0]);
        Ok(body)
    }

    fn make_reply(
        outgoing: &outbox::Sender,
        budget: &Arc<ConnBudget>,
        opcode: u16,
    ) -> TestResult<ReplyTo> {
        let header = Header {
            flags: 0,
            lane: 0,
            opcode,
            request_id: 1,
            body_len: 0,
        };
        let permits = budget.try_admit(1).ok_or("admit failed")?;
        Ok(ReplyTo::for_test(outgoing.clone(), header, 0, permits))
    }

    #[test]
    fn reauth_cancels_active_push_subscriptions_and_failed_auth_keeps_them() -> TestResult {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?;
        rt.block_on(async {
            let service = Arc::new(HeldClaimService::default());
            let mut context = make_context(Arc::clone(&service));
            let guards = Connections::default();
            let budget = ConnBudget::new(InFlight::default(), guards, Node::new(&guards));
            let (outgoing, _rx) = outbox::channel();

            let body = subscribe_body()?;
            let header = Header {
                flags: FLAG_CUSTOM_PAYLOAD,
                lane: 0,
                opcode: Opcode::FlowPushSubscribe.code(),
                request_id: 1,
                body_len: u32::try_from(body.len())?,
            };
            let sub_reply = make_reply(&outgoing, &budget, Opcode::FlowPushSubscribe.code())?;
            push::subscribe(
                &mut context,
                (&outgoing, &budget),
                &header,
                &body,
                sub_reply,
            );

            let cancel = service
                .cancellation
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
                .ok_or("push subscription must start claim with cancellation")?;
            assert!(!cancel.is_cancelled());
            assert!(context.subscriptions.is_some());

            // Failed AUTH leaves existing push subscriptions intact.
            let fail_reply = make_reply(&outgoing, &budget, Opcode::Auth.code())?;
            let checking = begin(&context, Ok((b"bob".to_vec(), b"bad".to_vec())), fail_reply)
                .ok_or("expected Checking")?;
            finish(&mut context, checking, Some(Ok(None)));
            assert!(!cancel.is_cancelled());
            assert!(context.subscriptions.is_some());

            // Successful re-AUTH cancels and clears all prior push subscriptions.
            let ok_reply = make_reply(&outgoing, &budget, Opcode::Auth.code())?;
            let checking = begin(&context, Ok((b"bob".to_vec(), b"ok".to_vec())), ok_reply)
                .ok_or("expected Checking")?;
            finish(&mut context, checking, Some(Ok(Some(Session::default()))));
            assert!(cancel.is_cancelled());
            assert!(context.subscriptions.is_none());
            Ok(())
        })
    }
}
