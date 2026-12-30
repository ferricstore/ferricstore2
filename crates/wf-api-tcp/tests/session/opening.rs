//! A client that connects to a member of a group that does not know its
//! users yet (ADR-063) waits for it, but not for what needs no user.

use std::io::Write;
use std::net::TcpStream;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use wf_api_tcp::session::{ClientRules, Server, ServerInfo};
use wf_application::authorization::AccessService;
use wf_application::commands::flow::{FlowCommand, FlowService, Term};
use wf_application::commands::queue::{
    ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome, QueueService, Reply,
    ServiceError,
};

use super::{Client, Scripted, TestResult, info, serving_as};

/// A member that has not caught up: who asks for its users waits here.
#[derive(Default)]
struct Behind(Mutex<Vec<Reply<()>>>);

impl Behind {
    /// Gives up on the group, once a client waits.
    fn give_up(&self) -> TestResult {
        for _ in 0..500 {
            let waiting =
                std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner));
            if !waiting.is_empty() {
                let give_up = |done: Reply<()>| done(Err(ServiceError::Unavailable));
                waiting.into_iter().for_each(give_up);
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        Err("no client waits".into())
    }
}

impl QueueService for Behind {
    fn create(&self, request: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        Scripted.create(request, reply);
    }

    fn claim(&self, request: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
        Scripted.claim(request, reply);
    }

    fn complete(&self, completions: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
        Scripted.complete(completions, reply);
    }
}

impl FlowService for Behind {
    fn execute(&self, command: FlowCommand, reply: Reply<Term>) {
        Scripted.execute(command, reply);
    }
}

impl AccessService for Behind {
    fn users_known(&self) -> bool {
        false
    }

    fn when_users_known(&self, done: Reply<()>) {
        let mut waiting = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        waiting.push(done);
    }
}

/// A plaintext client a server refuses anyway is told so at once.
#[test]
fn a_client_that_needs_tls_does_not_wait_for_the_users() -> TestResult {
    let running = serving_as(Arc::<Behind>::default(), |port| ServerInfo {
        clients: ClientRules {
            require_tls: true,
            ..ClientRules::default()
        },
        ..info(port)
    })?;
    let mut client = Client::connect(&running)?;
    client
        .stream
        .set_read_timeout(Some(Duration::from_secs(3)))?;
    let why = client.receive()?.body;
    let why = String::from_utf8_lossy(&why);
    assert!(why.contains("TLS required"), "{why}");
    Ok(())
}

/// What a client that is turned away sends is read so that it can see why,
/// and no more than a request or two of it.
#[test]
fn a_client_that_is_turned_away_cannot_go_on_sending() -> TestResult {
    let behind = Arc::<Behind>::default();
    let running = serving_as(Arc::clone(&behind) as Arc<_>, info)?;
    let mut client = Client::connect(&running)?;
    let mut sending: TcpStream = client.stream.try_clone()?;
    behind.give_up()?;
    let began = Instant::now();
    let chunk = vec![0_u8; 64 * 1024];
    while sending.write_all(&chunk).is_ok() {
        if began.elapsed() > Duration::from_secs(5) {
            break;
        }
    }
    let took = began.elapsed();
    assert!(took < Duration::from_millis(500), "it sent for {took:?}");
    drop(client.receive());
    Ok(())
}

/// A server that stops does not wait for a client it never let in.
#[test]
fn a_stopping_server_does_not_wait_for_who_waits_for_the_users() -> TestResult {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_io()
        .enable_time()
        .build()?;
    let listener = runtime.block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))?;
    let address = listener.local_addr()?;
    let behind = Arc::<Behind>::default();
    let service = Arc::clone(&behind) as Arc<_>;
    let server = {
        let _entered = runtime.enter();
        Server::start(listener, None, service, Arc::new(info(address.port())))
    };
    let _client = TcpStream::connect(address)?;
    for _ in 0..500 {
        if !behind
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let began = Instant::now();
    assert_eq!(runtime.block_on(server.drain(Duration::from_secs(3))), 0);
    let took = began.elapsed();
    assert!(took < Duration::from_secs(2), "it waited for {took:?}");
    Ok(())
}
