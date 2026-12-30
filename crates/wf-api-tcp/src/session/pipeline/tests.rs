use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex, PoisonError};

use wf_application::authorization::{AccessService, Session};
use wf_application::commands::flow::{FlowCommand, FlowService, Term};
use wf_application::commands::queue::{
    Cancellation, ClaimFlows, ClaimedFlow, Closed, CompleteFlow, CreateFlows, ItemOutcome,
    QueueService, Reply,
};

use crate::codec::Value;
use crate::frame::Opcode;

use super::super::auth::Limiter;
use super::super::budget::Node;
use super::super::dispatch::Context;
use super::super::stop::Stop;
use super::super::watchers::Watching;
use super::super::{ClientRules, Connections, InFlight, ServerInfo};
use super::run_claim;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[derive(Default)]
struct CaptureClaim {
    cancellation: Mutex<Option<Cancellation>>,
}

impl QueueService for CaptureClaim {
    fn create(&self, _: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }

    fn claim(&self, request: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
        *self
            .cancellation
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = request.cancellation;
        reply(Ok(Vec::new()));
    }

    fn complete(&self, _: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }
}

impl FlowService for CaptureClaim {
    fn execute(&self, _: FlowCommand, reply: Reply<Term>) {
        reply(Ok(Term::Nil));
    }
}

impl AccessService for CaptureClaim {}

fn make_context(service: Arc<CaptureClaim>) -> Context {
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

fn encode_claim_body(block_ms: Option<i64>) -> TestResult<Vec<u8>> {
    let mut entries = vec![
        (b"type".to_vec(), Value::Bin(b"jobs".to_vec())),
        (b"state".to_vec(), Value::Bin(b"queued".to_vec())),
        (b"worker".to_vec(), Value::Bin(b"w1".to_vec())),
    ];
    if let Some(ms) = block_ms {
        entries.push((b"block_ms".to_vec(), Value::Int(ms)));
    }
    let mut out = Vec::new();
    Value::Map(entries)
        .encode(&mut out)
        .map_err(|_| "encode failed")?;
    Ok(out)
}

#[test]
fn pipeline_blocking_claim_binds_connection_cancellation() -> TestResult {
    let service = Arc::new(CaptureClaim::default());
    let context = make_context(Arc::clone(&service));

    let blocking_body = encode_claim_body(Some(5_000))?;
    run_claim(
        &context,
        Opcode::FlowClaimDue,
        Some(&blocking_body),
        Box::new(|_| {}),
    );
    let captured = service
        .cancellation
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
        .ok_or("blocking pipeline claim must attach cancellation")?;
    assert!(!captured.is_cancelled());
    context.closed.cancel();
    assert!(captured.is_cancelled());

    // Non-blocking pipeline claim leaves cancellation unset.
    let non_blocking_body = encode_claim_body(None)?;
    run_claim(
        &context,
        Opcode::FlowClaimDue,
        Some(&non_blocking_body),
        Box::new(|_| {}),
    );
    assert!(
        service
            .cancellation
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_none()
    );
    Ok(())
}
