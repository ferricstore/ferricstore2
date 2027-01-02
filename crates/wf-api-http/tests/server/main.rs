//! The HTTP listener (ADR-038) end to end: a blocking client on a raw
//! socket against a listener in front of a scripted node, so every byte on
//! the wire is hyper's and the adapter's.
//!
//! The scripted node answers `FLOW.GET` by the id asked (`node::Scripted`),
//! parks a waiting claim until it is cancelled, and keeps a real view of
//! the users, taking `secret` as the password of a user who has one.

#![forbid(unsafe_code)]

mod client;
mod commands;
mod connection;
mod console;
mod deadline;
mod hosts;
mod node;
mod probes;
mod refusals;
mod tls;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use wf_api_http::server::{Node, Server, Settings, Tls};
use wf_application::commands::gateway::NoMembers;

use client::Client;
use node::Scripted;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// A batch of one claim that waits until a Flow arrives.
const WAITING_CLAIM: &str = r#"{"commands":[["FLOW.CLAIM_DUE","jobs","WORKER","w","BLOCK","0"]]}"#;

/// A listener on a loopback port; dropping it stops its runtime.
struct Running {
    runtime: tokio::runtime::Runtime,
    address: SocketAddr,
    node: Arc<Scripted>,
    server: Option<Server>,
}

impl Running {
    /// A plain listener with `settings` in front of a new scripted node.
    fn start(settings: Settings) -> TestResult<Self> {
        Self::start_with(Scripted::open(), settings, None)
    }

    /// A listener with `settings` in front of `node`, through `tls` when
    /// given.
    fn start_with(
        node: Arc<Scripted>,
        settings: Settings,
        tls: Option<Arc<Tls>>,
    ) -> TestResult<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_io()
            .enable_time()
            .build()?;
        let listener = runtime.block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))?;
        let address = listener.local_addr()?;
        let (ready, leads) = (Arc::clone(&node), Arc::clone(&node));
        let behind = Node {
            service: Arc::clone(&node) as Arc<_>,
            members: Arc::new(NoMembers),
            ready: Arc::new(move || ready.is_ready()),
            leads: Arc::new(move || leads.is_leader()),
        };
        let server = {
            let _entered = runtime.enter();
            Server::start(listener, tls, behind, settings)?
        };
        Ok(Self {
            runtime,
            address,
            node,
            server: Some(server),
        })
    }

    /// A client on a new connection.
    fn client(&self) -> TestResult<Client> {
        Client::connect(self.address)
    }

    /// Stops the listener within `grace`: how many connections were still
    /// open.
    fn drain(&mut self, grace: Duration) -> TestResult<usize> {
        let server = self
            .server
            .take()
            .ok_or("the listener was stopped before")?;
        Ok(self.runtime.block_on(server.drain(grace)))
    }
}

/// Waits until `met` holds, at most ten seconds: a busy machine took more
/// than two for the 400 answers one test asks for.
fn eventually(mut met: impl FnMut() -> bool) -> TestResult {
    for _ in 0..2_000 {
        if met() {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Err("it did not happen within ten seconds".into())
}
