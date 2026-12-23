//! The HTTP listener (ADR-038): HTTP/1.1 with keep-alive through hyper,
//! plain or TLS.
//!
//! `POST /v1/commands` runs a batch of commands for the user its
//! credentials sign in, as `ferricstore-http` does. `GET /health` answers
//! while the node runs, `GET /ready` while it takes work, and `GET
//! /leader` on the member that leads its group, for a balancer that must
//! send requests there.
//!
//! [`Server`] takes connections until it is stopped (ADR-033): it then
//! takes no more, ends the waiting claims, and lets the requests in flight
//! finish.

mod accept;
mod batch;
mod body;
mod commands;
mod gauge;
mod route;
mod settings;
mod stall;
mod tls;

use std::sync::Arc;
use std::time::Duration;

use hyper_util::server::graceful::GracefulShutdown;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;
use wf_application::commands::flow::NodeService;
use wf_application::commands::gateway::Members;

use crate::middleware::gate::Gate;

pub use crate::middleware::sessions::Keep;
pub use gauge::Gauge;
pub use settings::{ClientRules, Settings};
pub use tls::Tls;

/// Something the node tells about itself when asked.
pub type Probe = Arc<dyn Fn() -> bool + Send + Sync>;

/// The node behind the listener.
#[derive(Clone)]
pub struct Node {
    /// Its commands and users.
    pub service: Arc<dyn NodeService>,
    /// Its group's members, for the member role commands (ADR-020).
    pub members: Arc<dyn Members + Send + Sync>,
    /// Whether it takes work (`/ready`).
    pub ready: Probe,
    /// Whether it leads its group, or is in none (`/leader`).
    pub leads: Probe,
}

/// What every connection shares.
struct Shared {
    node: Node,
    settings: Settings,
    /// Who a request runs as.
    gate: Arc<Gate>,
    /// Room for batches to run at once.
    in_flight: Semaphore,
    /// Whether the listener has TLS.
    secure: bool,
    /// Whether the server stops.
    stopping: watch::Receiver<bool>,
    counts: Arc<gauge::Counts>,
}

/// A running listener.
pub struct Server {
    stop: watch::Sender<bool>,
    /// The task that takes connections; it gives back what tells the open
    /// ones to finish.
    accepting: JoinHandle<GracefulShutdown>,
    /// Each connection holds one until it ends.
    slots: Arc<Semaphore>,
    max: u32,
    counts: Arc<gauge::Counts>,
}

impl Server {
    /// Serves `listener` on the current Tokio runtime, through `tls` when
    /// given.
    ///
    /// # Errors
    /// The system gave no random key for the kept sessions.
    ///
    /// # Panics
    /// Called outside a Tokio runtime.
    pub fn start(
        listener: TcpListener,
        tls: Option<Arc<Tls>>,
        node: Node,
        settings: Settings,
    ) -> Result<Self, String> {
        let gate = Gate::new(Arc::clone(&node.service), settings.sessions)?;
        let max = settings.max_connections.max(1);
        let slots = Arc::new(Semaphore::new(usize::try_from(max).unwrap_or(1)));
        let in_flight = usize::try_from(settings.max_in_flight.max(1)).unwrap_or(1);
        let (stop, stopping) = watch::channel(false);
        let counts = Arc::<gauge::Counts>::default();
        let shared = Arc::new(Shared {
            node,
            settings,
            gate,
            in_flight: Semaphore::new(in_flight),
            secure: tls.is_some(),
            stopping: stopping.clone(),
            counts: Arc::clone(&counts),
        });
        let taking = accept::run(listener, tls, shared, Arc::clone(&slots), stopping);
        Ok(Self {
            stop,
            accepting: tokio::spawn(taking),
            slots,
            max,
            counts,
        })
    }

    /// What tells how many connections it holds and how it answered
    /// (ADR-051).
    #[must_use]
    pub fn gauge(&self) -> Gauge {
        Gauge {
            slots: Arc::clone(&self.slots),
            max: self.max,
            counts: Arc::clone(&self.counts),
        }
    }

    /// Stops: the listener closes, waiting claims end, idle connections
    /// close and each request in flight is answered before its connection
    /// closes. This waits until every connection closed or `grace`
    /// passed. How many connections were still open.
    pub async fn drain(self, grace: Duration) -> usize {
        self.stop.send_replace(true);
        let open = || {
            usize::try_from(self.max)
                .unwrap_or(usize::MAX)
                .saturating_sub(self.slots.available_permits())
        };
        let Ok(graceful) = self.accepting.await else {
            return open();
        };
        match tokio::time::timeout(grace, graceful.shutdown()).await {
            Ok(()) => 0,
            Err(_) => open(),
        }
    }
}
