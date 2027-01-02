//! A server's stop (ADR-033), as Elixir's `prep_stop` stops its listener:
//! the listeners close, then every open connection is told to go
//! (`GOAWAY`, carrying the grace) and still answers what its client sends
//! meanwhile; the stop ends once every connection closed, or once the
//! grace passed.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;
use wf_application::commands::flow::NodeService;

use crate::{frame, response};

use super::gauge::{Gauge, Taking};
use super::watchers::Watchers;
use super::{ServerInfo, Shared, Tls, accept};

/// The `GOAWAY` opcode, as Elixir's native protocol numbers it.
const GOAWAY: u16 = 0x000A;

/// Where a server is in its stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Serving,
    /// The listeners close.
    Closing,
    /// Clients are told to go, with this grace.
    Going(Duration),
}

/// What a listener and a connection see of their server's stop.
#[derive(Clone)]
pub(super) struct Stop(Option<watch::Receiver<Stage>>);

impl Stop {
    /// A stop that never comes, for a server served until its listener
    /// fails.
    pub(super) const fn never() -> Self {
        Self(None)
    }

    /// A stop that a test brings about: by calling what it gets beside it,
    /// with the grace.
    #[cfg(test)]
    pub(super) fn on_call() -> (impl Fn(Duration), Self) {
        let (stage, seen) = watch::channel(Stage::Serving);
        let go = move |grace| {
            stage.send_replace(Stage::Going(grace));
        };
        (go, Self(Some(seen)))
    }

    /// Resolves once the server stops taking connections; never for one
    /// that does not.
    pub(super) async fn closing(self) {
        let Some(mut stage) = self.0 else {
            std::future::pending::<()>().await;
            return;
        };
        if stage
            .wait_for(|stage| *stage != Stage::Serving)
            .await
            .is_err()
        {
            std::future::pending::<()>().await;
        }
    }

    /// The grace, once, when the server tells its clients to go: `None`
    /// before, and after it was given. Looking costs one atomic load while
    /// the stop stands as last seen. The connection's task is woken to look
    /// when clients are told (`Watchers`), where a future of its own cost
    /// every connection a quarter of a kilobyte (ADR-039).
    pub(super) fn told(&mut self) -> Option<Duration> {
        let stage = self.0.as_mut()?;
        let ended = match stage.has_changed() {
            Ok(false) => return None,
            Ok(true) => false,
            // The server ended its stop; what it last said still stands.
            Err(_) => true,
        };
        let said = *stage.borrow_and_update();
        if let Stage::Going(grace) = said {
            self.0 = None;
            return Some(grace);
        }
        if ended {
            self.0 = None;
        }
        None
    }
}

/// Runs `work` until it ends; `None` once `stop` resolves first.
pub(super) async fn until<F: Future>(
    work: F,
    mut stop: Pin<&mut impl Future<Output = ()>>,
) -> Option<F::Output> {
    let mut work = Box::pin(work);
    std::future::poll_fn(|context| {
        if let Poll::Ready(output) = work.as_mut().poll(context) {
            return Poll::Ready(Some(output));
        }
        if stop.as_mut().poll(context).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

/// The `GOAWAY` frame telling a client to go within `grace`: lane 0,
/// request 0, as Elixir pushes it; empty when it cannot be encoded.
pub(super) fn goaway(grace: Duration) -> Vec<u8> {
    let header = frame::Header {
        flags: 0,
        lane: 0,
        opcode: GOAWAY,
        request_id: 0,
        body_len: 0,
    };
    let grace_ms = u64::try_from(grace.as_millis()).unwrap_or(u64::MAX);
    let mut out = Vec::new();
    let encoded = response::goaway(grace_ms)
        .ok()
        .and_then(|body| header.encode_response(0, &body, &mut out).ok());
    if encoded.is_none() {
        out.clear();
    }
    out
}

/// A running server: its listeners take connections until it stops.
pub struct Server {
    stage: watch::Sender<Stage>,
    listeners: Vec<JoinHandle<()>>,
    slots: Arc<Semaphore>,
    max: u32,
    watchers: Arc<Watchers>,
    taking: Arc<Taking>,
}

impl Server {
    /// Serves the plain `listener` and, with `tls`, its TLS listener on the
    /// current Tokio runtime, sharing one connection limit and the node's
    /// byte limits (ADR-028).
    ///
    /// # Panics
    /// Called outside a Tokio runtime.
    #[must_use]
    pub fn start(
        listener: TcpListener,
        tls: Option<(TcpListener, Arc<Tls>)>,
        service: Arc<dyn NodeService>,
        info: Arc<ServerInfo>,
    ) -> Self {
        let max = info.connections.max.max(1);
        let (stage, stop) = watch::channel(Stage::Serving);
        let shared = Shared::new(service, info, Stop(Some(stop)));
        let mut listeners = Vec::with_capacity(2);
        if let Some((secured, tls)) = tls {
            listeners.push(tokio::spawn(accept(
                secured,
                Some(tls),
                Arc::clone(&shared),
            )));
        }
        let slots = Arc::clone(&shared.slots);
        let watchers = Arc::clone(&shared.watchers);
        let taking = Arc::clone(&shared.taking);
        listeners.push(tokio::spawn(accept(listener, None, shared)));
        Self {
            stage,
            listeners,
            slots,
            max,
            watchers,
            taking,
        }
    }

    /// What tells how many connections it holds (ADR-051).
    #[must_use]
    pub fn gauge(&self) -> Gauge {
        Gauge {
            slots: Arc::clone(&self.slots),
            max: self.max,
            taking: Arc::clone(&self.taking),
        }
    }

    /// Stops: the listeners close, then every open connection is told to
    /// go within `grace` (`GOAWAY`), and this waits until each closed or
    /// `grace` passed. How many connections were still open.
    pub async fn drain(self, grace: Duration) -> usize {
        self.stage.send_replace(Stage::Closing);
        for listener in self.listeners {
            // A listener that ended on its own has closed as well.
            let _closed = listener.await;
        }
        self.stage.send_replace(Stage::Going(grace));
        // Each connection looks at the stop when its task wakes.
        self.watchers.wake();
        // Each connection holds a slot until it ends.
        let every = self.slots.acquire_many(self.max);
        if tokio::time::timeout(grace, every).await.is_ok() {
            return 0;
        }
        usize::try_from(self.max)
            .unwrap_or(usize::MAX)
            .saturating_sub(self.slots.available_permits())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::watch;

    use super::{Stage, Stop};

    const GRACE: Duration = Duration::from_secs(3);

    #[test]
    fn a_connection_is_told_to_go_once_with_the_grace() {
        assert_eq!(Stop::never().told(), None);

        let (stage, seen) = watch::channel(Stage::Serving);
        let mut stop = Stop(Some(seen));
        assert_eq!(stop.told(), None);
        // The listeners closing tells no client to go.
        stage.send_replace(Stage::Closing);
        assert_eq!(stop.told(), None);
        stage.send_replace(Stage::Going(GRACE));
        assert_eq!(stop.told(), Some(GRACE));
        assert_eq!(stop.told(), None, "told twice");
    }

    #[test]
    fn a_connection_that_starts_as_clients_are_told_to_go_is_told_at_its_first_look() {
        let (stage, seen) = watch::channel(Stage::Serving);
        let server = Stop(Some(seen));
        stage.send_replace(Stage::Closing);
        stage.send_replace(Stage::Going(GRACE));
        // Each connection has its server's stop as the server first saw it.
        let mut late = server.clone();
        assert_eq!(late.told(), Some(GRACE));
        // As has one whose server ended its stop meanwhile.
        let mut later = server.clone();
        drop(stage);
        assert_eq!(later.told(), Some(GRACE));
    }

    #[test]
    fn a_connection_whose_server_is_gone_is_never_told() {
        let (stage, seen) = watch::channel(Stage::Serving);
        let mut stop = Stop(Some(seen));
        drop(stage);
        assert_eq!(stop.told(), None);
        assert!(
            stop.0.is_none(),
            "it still looks for a stop that cannot come"
        );
    }
}
