use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex, PoisonError};

use wf_application::authorization::{AccessService, Credential, Session, User, Users};
use wf_application::commands::flow::{FlowCommand, FlowService, Term};
use wf_application::commands::queue::{
    Cancellation, ClaimFlows, ClaimedFlow, Closed, CompleteFlow, CreateFlows, ItemOutcome,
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
        closed: Closed::new(),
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

/// The session signing in as `name` makes.
fn signed_in(name: &[u8]) -> TestResult<Session> {
    let users = Users::default();
    users.put(name, Some(User::default_user()));
    match users.credential(name, 0) {
        Credential::Open(session) => Ok(session),
        other => Err(format!("expected a user without a password, got {other:?}").into()),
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

        // Signing in as another user cancels the claims of the prior
        // user's push subscriptions and clears them.
        let ok_reply = make_reply(&outgoing, &budget, Opcode::Auth.code())?;
        let checking = begin(&context, Ok((b"bob".to_vec(), b"ok".to_vec())), ok_reply)
            .ok_or("expected Checking")?;
        finish(&mut context, checking, Some(Ok(Some(signed_in(b"bob")?))));
        assert!(cancel.is_cancelled());
        assert!(context.subscriptions.is_none());
        Ok(())
    })
}

/// The last user with a password may be gone since the connection opened:
/// protected mode then keeps out who signs in from another host without one.
#[test]
fn protected_mode_keeps_out_who_signs_in_once_nobody_has_a_password() -> TestResult {
    let mut context = make_context(Arc::new(HeldClaimService::default()));
    let info = Arc::get_mut(&mut context.info).ok_or("shared settings")?;
    info.clients.protected_mode = true;
    let (outgoing, _replies) = outbox::channel();
    let budget = ConnBudget::new(
        InFlight::default(),
        Connections::default(),
        Arc::clone(&context.node),
    );
    let another = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7));
    for (peer, user) in [
        (another, &b"default"[..]),
        (IpAddr::V4(Ipv4Addr::LOCALHOST), b"bob"),
    ] {
        context.peer = peer;
        let reply = make_reply(&outgoing, &budget, Opcode::Auth.code())?;
        let checking = begin(&context, Ok((b"bob".to_vec(), b"any".to_vec())), reply)
            .ok_or("expected Checking")?;
        finish(&mut context, checking, Some(Ok(Some(signed_in(b"bob")?))));
        assert_eq!(context.session.user(), user, "{peer}");
    }
    Ok(())
}
