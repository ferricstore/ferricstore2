//! A server's stop (ADR-033), as Elixir's `prep_stop` stops its listener:
//! the listeners close, then every open connection is told to go
//! (`GOAWAY`, carrying the grace) and still answers what its client sends
//! meanwhile; the stop ends once every connection closed, or once the
//! grace passed.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;
use wf_application::commands::flow::NodeService;

use crate::{frame, response};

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

/// Cached-waker waiter for [`Stop::told`]: polls the underlying `watch` future
/// once to register the task waker, then checks `probe.has_changed()` with one
/// lock-free atomic load until the server begins shutting down or the waker
/// changes.
pub(super) struct ToldWait {
    probe: watch::Receiver<Stage>,
    fut: Pin<Box<dyn Future<Output = Duration> + Send>>,
    waker: Option<Waker>,
}

impl ToldWait {
    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Duration> {
        if self.waker.as_ref().is_some_and(|w| w.will_wake(cx.waker()))
            && matches!(self.probe.has_changed(), Ok(false))
        {
            return Poll::Pending;
        }
        match self.fut.as_mut().poll(cx) {
            Poll::Ready(grace) => Poll::Ready(grace),
            Poll::Pending => {
                self.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

async fn wait_told(mut stage: watch::Receiver<Stage>) -> Duration {
    let going = stage
        .wait_for(|stage| matches!(stage, Stage::Going(_)))
        .await
        .ok()
        .map(|stage| *stage);
    match going {
        Some(Stage::Going(grace)) => grace,
        _ => std::future::pending().await,
    }
}

impl Stop {
    /// A stop that never comes, for a server served until its listener
    /// fails.
    pub(super) const fn never() -> Self {
        Self(None)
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

    /// Returns a lock-free-guarded waiter for `Stage::Going(grace)`, or `None`
    /// for a server that never stops.
    pub(super) fn told_wait(self) -> Option<Box<ToldWait>> {
        let rx = self.0?;
        let probe = rx.clone();
        Some(Box::new(ToldWait {
            probe,
            fut: Box::pin(wait_told(rx)),
            waker: None,
        }))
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
        listeners.push(tokio::spawn(accept(listener, None, shared)));
        Self {
            stage,
            listeners,
            slots,
            max,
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
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake, Waker};
    use std::time::Duration;

    use tokio::sync::watch;

    use super::{Stage, Stop};

    struct CountingWaker(AtomicUsize);

    impl Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }

    #[test]
    fn told_wait_wakes_across_closing_to_going_and_waker_migration() {
        assert!(Stop::never().told_wait().is_none());

        let (tx, rx) = watch::channel(Stage::Serving);
        let Some(mut wait) = Stop(Some(rx)).told_wait() else {
            return;
        };

        let w1 = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker1 = Waker::from(Arc::clone(&w1));
        let mut cx1 = Context::from_waker(&waker1);
        for _ in 0..8 {
            assert_eq!(wait.poll(&mut cx1), Poll::Pending);
        }

        // Switching tasks/wakers must re-register the new waker cleanly.
        let w2 = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker2 = Waker::from(Arc::clone(&w2));
        let mut cx2 = Context::from_waker(&waker2);
        assert_eq!(wait.poll(&mut cx2), Poll::Pending);

        // `Closing` consumes the first watch notification; polling must re-arm
        // so `Going(grace)` wakes `w2` and resolves immediately.
        tx.send_replace(Stage::Closing);
        assert_eq!(w2.0.load(Ordering::Acquire), 1);
        assert_eq!(wait.poll(&mut cx2), Poll::Pending);

        let grace = Duration::from_secs(3);
        tx.send_replace(Stage::Going(grace));
        assert_eq!(w2.0.load(Ordering::Acquire), 2);
        assert_eq!(wait.poll(&mut cx2), Poll::Ready(grace));
    }
}
