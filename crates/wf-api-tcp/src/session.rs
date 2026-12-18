//! FSNP v1 sessions over TCP (ADR-011).
//!
//! [`Server`] accepts connections and runs each one as a task, until it is
//! stopped (ADR-033); [`serve`] until its listener fails. A connection
//! reads frames, dispatches each to the queue service without waiting for
//! it, and a writer task sends the replies. Replies on one lane leave in
//! request order; lanes are independent. The service calls back after the
//! decision is durable, from any thread.

mod auth;
mod budget;
mod cluster;
mod complete_claim;
mod connection;
mod deadline;
mod dispatch;
mod exec;
mod generic;
mod mutate_many;
mod negotiated;
mod pipeline;
mod push;
mod stop;
mod tls;
mod translate;
mod untaken;
mod watchers;

#[cfg(test)]
mod auth_watch_tests;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};

use crate::{frame, response};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use wf_application::commands::flow::NodeService;
use wf_application::commands::queue::Cancellation;

pub use stop::Server;
pub use tls::Tls;

/// What the handshake tells clients about this server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerInfo {
    /// Node name.
    pub node: String,
    /// Advertised host.
    pub host: String,
    /// Native protocol port.
    pub port: u16,
    /// Number of shards.
    pub shard_count: u16,
    /// Whether clients' `now_ms` reaches the node. Off in production: the
    /// node then decides due times and leases with its own clock, so a
    /// client cannot claim a future Flow early or take a live lease by
    /// sending a later time (ADR-015). Tests and parity probes turn it on.
    pub client_clock: bool,
    /// What one connection may have in flight (ADR-017).
    pub in_flight: InFlight,
    /// A replicated node's group members by id, for `SHARDS` (ADR-018);
    /// empty for a node that is not replicated.
    pub members: BTreeMap<u64, Endpoint>,
    /// How many connections the listener holds and how long a started
    /// frame may take (audit gaps G66, G67).
    pub connections: Connections,
    /// Whether the node serves a health port, as
    /// `FERRICSTORE.CAPABILITIES` tells (audit gap G73).
    pub health: bool,
    /// The advertised TLS port, when the node serves TLS (ADR-028).
    pub tls_port: Option<u16>,
    /// Which clients the listener turns away.
    pub clients: ClientRules,
}

/// Which clients the listener turns away (ADR-028, ADR-030).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClientRules {
    /// The plain port refuses every connection (ADR-028).
    pub require_tls: bool,
    /// Clients on other hosts are turned away while no user has a password
    /// (Elixir's protected mode; ADR-030).
    pub protected_mode: bool,
}

/// The listener's guards, as Elixir's `maxclients`,
/// `native_frame_assembly_timeout_ms`, `native_idle_timeout_ms`,
/// `native_send_timeout_ms`, `native_max_response_bytes`,
/// `native_max_outbound_bytes_per_connection`,
/// `native_max_global_inbound_buffer_bytes` and
/// `native_max_global_outbound_bytes`, with their defaults.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Connections {
    /// Connections held at once; the listener takes the next one only when
    /// one closes, as Ranch does past `max_connections`.
    pub max: u32,
    /// How long a frame may take once its first byte arrived: the rest of
    /// its header, and its body once the connection admits it. A frame
    /// not finished in time closes the connection, since the stream
    /// cannot be resynced.
    pub frame_timeout: std::time::Duration,
    /// How long a connection with no request in flight may send nothing
    /// before it is closed.
    pub idle_timeout: std::time::Duration,
    /// How long one write of replies may wait for the client to read
    /// before the connection is closed.
    pub send_timeout: std::time::Duration,
    /// The largest reply body; a larger one is answered with a bad
    /// request instead.
    pub max_response_bytes: u32,
    /// Reply bytes one connection may have waiting to be written; a reply
    /// past it closes the connection.
    pub max_outbound_bytes: u64,
    /// Request body bytes every connection together may have in flight;
    /// past it a connection's reader waits, as past its own (ADR-017).
    pub node_inbound_bytes: u32,
    /// Reply bytes every connection together may have waiting to be
    /// written; a reply past it closes its connection.
    pub node_outbound_bytes: u64,
}

impl Default for Connections {
    fn default() -> Self {
        Self {
            max: 10_000,
            frame_timeout: std::time::Duration::from_secs(15),
            idle_timeout: std::time::Duration::from_secs(90),
            send_timeout: std::time::Duration::from_secs(15),
            max_response_bytes: 64 * 1024 * 1024,
            max_outbound_bytes: 128 * 1024 * 1024,
            node_inbound_bytes: 256 * 1024 * 1024,
            node_outbound_bytes: 512 * 1024 * 1024,
        }
    }
}

/// Where clients reach one member (ADR-018).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Endpoint {
    /// Node name.
    pub node: String,
    /// Advertised host.
    pub host: String,
    /// Native protocol port.
    pub port: u16,
}

/// What one connection may have read and not yet answered before its reader
/// waits for replies to be written (ADR-017). A client that sends faster than
/// the node answers, or never reads its replies, is then held back by TCP.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InFlight {
    /// Requests.
    pub requests: u32,
    /// Request body bytes; a larger request waits until nothing else on the
    /// connection is in flight.
    pub bytes: u32,
}

impl Default for InFlight {
    fn default() -> Self {
        Self {
            requests: 4_096,
            bytes: 64 * 1024 * 1024,
        }
    }
}

/// How often the single server-wide auth watcher polls
/// [`wf_application::authorization::AccessService::auth_generation`].
const AUTH_POLL: Duration = Duration::from_millis(200);

/// Spawns one shared watcher task for the entire server when the service
/// exposes a monotonic auth generation counter; exits cleanly once all
/// receivers (`Shared` and open connections) are dropped. At a change it
/// wakes every connection, which then looks at the users (ADR-039).
fn spawn_auth_watcher(
    service: &Arc<dyn NodeService>,
    watchers: &Arc<watchers::Watchers>,
) -> Option<watch::Receiver<u64>> {
    let initial = service.auth_generation()?;
    let (tx, rx) = watch::channel(initial);
    let weak = Arc::downgrade(service);
    let watchers = Arc::clone(watchers);
    tokio::spawn(async move {
        let mut last = initial;
        let mut closed = Box::pin(tx.closed());
        loop {
            if stop::until(tokio::time::sleep(AUTH_POLL), closed.as_mut())
                .await
                .is_none()
            {
                return;
            }
            let Some(service) = weak.upgrade() else {
                return;
            };
            if let Some(current) = service.auth_generation()
                && current != last
            {
                last = current;
                tx.send_replace(current);
                // Each connection looks at the users when its task wakes.
                watchers.wake();
            }
        }
    });
    Some(rx)
}

/// What every listener shares: the connection slots, the node's byte
/// limits and the client numbers.
struct Shared {
    service: Arc<dyn NodeService>,
    info: Arc<ServerInfo>,
    slots: Arc<Semaphore>,
    node: Arc<budget::Node>,
    clients: AtomicU64,
    limiter: Arc<auth::Limiter>,
    stop: stop::Stop,
    auth_watch: Option<watch::Receiver<u64>>,
    /// Every connection's task, woken when the server tells clients to go
    /// or the users change (ADR-039).
    watchers: Arc<watchers::Watchers>,
}

impl Shared {
    fn new(service: Arc<dyn NodeService>, info: Arc<ServerInfo>, stop: stop::Stop) -> Arc<Self> {
        let watchers = Arc::default();
        let auth_watch = spawn_auth_watcher(&service, &watchers);
        Arc::new(Self {
            slots: Arc::new(Semaphore::new(
                usize::try_from(info.connections.max.max(1)).unwrap_or(1),
            )),
            node: budget::Node::new(&info.connections),
            clients: AtomicU64::new(0),
            // The node's one limiter (ADR-038): an attempt on another
            // port counts here.
            limiter: service.attempts().unwrap_or_default(),
            service,
            info,
            stop,
            auth_watch,
            watchers,
        })
    }

    fn context(&self, peer: std::net::IpAddr, place: OwnedSemaphorePermit) -> dispatch::Context {
        let client_id = self
            .clients
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        dispatch::Context {
            service: Arc::clone(&self.service),
            info: Arc::clone(&self.info),
            client_id,
            closed: Cancellation::new(),
            node: Arc::clone(&self.node),
            session: self.service.session(),
            peer,
            limiter: Arc::clone(&self.limiter),
            stop: self.stop.clone(),
            subscriptions: None,
            watching: watchers::Watching::new(Arc::clone(&self.watchers)),
            _place: Some(place),
        }
    }
}

/// Accepts connections on the plain `listener` and, with `tls`, on its TLS
/// listener, sharing one connection limit and the node's byte limits
/// (ADR-028), for as long as its task runs.
pub async fn serve_listeners(
    listener: TcpListener,
    tls: Option<(TcpListener, Arc<Tls>)>,
    service: Arc<dyn NodeService>,
    info: Arc<ServerInfo>,
) {
    let shared = Shared::new(service, info, stop::Stop::never());
    if let Some((secured, tls)) = tls {
        tokio::spawn(accept(secured, Some(tls), Arc::clone(&shared)));
    }
    accept(listener, None, shared).await;
}

/// Accepts connections on `listener` for as long as its task runs; each connection runs
/// as its own task on the current Tokio runtime.
pub async fn serve(listener: TcpListener, service: Arc<dyn NodeService>, info: Arc<ServerInfo>) {
    serve_listeners(listener, None, service, info).await;
}

/// Takes `listener`'s connections, through `tls` when given, until the
/// server stops taking them, and then closes it.
async fn accept(listener: TcpListener, tls: Option<Arc<Tls>>, shared: Arc<Shared>) {
    let mut closing = Box::pin(shared.stop.clone().closing());
    let mut untaken = untaken::Untaken::default();
    loop {
        // At the limit the listener waits for a connection to close before
        // it takes the next (audit gap G67).
        let slots = Arc::clone(&shared.slots);
        let Some(Ok(slot)) = stop::until(slots.acquire_owned(), closing.as_mut()).await else {
            return;
        };
        let Some(taken) = stop::until(listener.accept(), closing.as_mut()).await else {
            return;
        };
        let (stream, peer) = match taken {
            Ok(taken) => taken,
            Err(error) => {
                // Out of open files, say: the listener stays, and takes
                // the next client once the node can (ADR-039).
                if untaken.wait(&error, closing.as_mut()).await {
                    continue;
                }
                return;
            }
        };
        // Small request and reply frames should leave at once.
        if stream.set_nodelay(true).is_err() {
            continue;
        }
        // Subscribe before capturing the connection's session so any auth
        // generation bump after `session()` is guaranteed to wake this watcher.
        let auth_watch = shared.auth_watch.clone();
        // The context keeps the connection's slot until the connection
        // ends, so its task holds the connection and nothing else
        // (ADR-039).
        let context = shared.context(peer.ip(), slot);
        // Spawn plain, TLS-refused, and TLS tasks separately so plain TCP
        // futures never pay for `TlsStream` / `TlsConn` state inside a
        // combined enum future.
        if let Some(tls) = tls.clone() {
            tokio::spawn(secured(stream, tls, context, auth_watch));
        } else if context.info.clients.require_tls {
            tokio::spawn(refuse_plaintext(stream, context));
        } else {
            tokio::spawn(connection::run_plain(stream, context, auth_watch));
        }
    }
}

/// Starts a connection after its TLS handshake, which must end within the
/// frame deadline. The connection then runs as a task of its own, which
/// holds nothing of the handshake (ADR-039).
async fn secured(
    stream: TcpStream,
    tls: Arc<Tls>,
    context: dispatch::Context,
    auth_watch: Option<watch::Receiver<u64>>,
) {
    let deadline = context.info.connections.frame_timeout;
    let peer = context.peer;
    match tokio::time::timeout(deadline, tls.acceptor().accept(stream)).await {
        Ok(Ok(stream)) => {
            tokio::spawn(connection::run_tls(stream, context, auth_watch));
        }
        Ok(Err(error)) => tracing::debug!("TLS handshake with {peer} failed: {error}"),
        Err(_) => tracing::debug!("TLS handshake with {peer} timed out"),
    }
}

/// Tells a plaintext client TLS is required, as Elixir does (an error on
/// lane 0, opcode 0 and request 0), and closes its connection, whose slot
/// `held` keeps until then.
async fn refuse_plaintext(mut stream: TcpStream, held: dispatch::Context) {
    if let Ok(peer) = stream.peer_addr() {
        tracing::debug!("plaintext client {} refused: TLS is required", peer.ip());
    }
    if let Some(out) = refusal("ERR TLS required: plaintext connections are not permitted") {
        // The connection closes either way.
        let _sent = tokio::io::AsyncWriteExt::write_all(&mut stream, &out).await;
    }
    drop(held);
}

/// The frame a connection refused before its first request gets: an error
/// on lane 0, opcode 0 and request 0, as Elixir sends it.
fn refusal(text: &str) -> Option<Vec<u8>> {
    let header = frame::Header {
        flags: 0,
        lane: 0,
        opcode: 0,
        request_id: 0,
        body_len: 0,
    };
    let mut out = Vec::new();
    let body = response::error(response::STATUS_ERROR, text).ok()?;
    header.encode_response(0, &body, &mut out).ok()?;
    Some(out)
}
