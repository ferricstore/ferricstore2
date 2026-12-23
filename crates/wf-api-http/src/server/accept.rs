//! The listener's connections: taken until the server stops, held to its
//! limit, and each served by hyper as HTTP/1.1 with keep-alive.

use std::convert::Infallible;
use std::future::Future;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::Poll;
use std::time::Duration;

use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::{GracefulShutdown, Watcher};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};

use super::stall::Stall;
use super::{Shared, Tls, route};

/// The most headers a request carries, as `ferricstore-http`'s
/// `max_headers`.
const MAX_HEADERS: usize = 100;
/// What the parser holds of a request's head before it gives up and
/// answers 431. A request needs a few hundred bytes; hyper's own limit is
/// some 400 KiB a connection.
const MAX_HEAD_BYTES: usize = 64 * 1024;
/// How long the listener waits after a failed accept (no descriptor left,
/// say) before it tries again.
const ACCEPT_PAUSE: Duration = Duration::from_millis(50);

/// Runs `work` until it ends; `None` once `stop` resolves first.
async fn until<F: Future>(
    work: F,
    mut stop: Pin<&mut impl Future<Output = ()>>,
) -> Option<F::Output> {
    let mut work = Box::pin(work);
    std::future::poll_fn(|context| {
        if let Poll::Ready(output) = work.as_mut().poll(context) {
            return Poll::Ready(Some(output));
        }
        stop.as_mut().poll(context).map(|()| None)
    })
    .await
}

/// Serves one connection until it ends: each request in turn, the last
/// one it may serve told to close.
async fn serve<S>(stream: S, peer: IpAddr, shared: Arc<Shared>, watcher: Watcher)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let settings = &shared.settings;
    let most = settings.max_keepalive_requests;
    let (head, idle) = (settings.header_timeout, settings.idle_timeout);
    let served = AtomicU32::new(0);
    let service = service_fn(move |request| {
        let shared = Arc::clone(&shared);
        let count = served.fetch_add(1, Ordering::Relaxed).saturating_add(1);
        let last = count >= most;
        async move { Ok::<_, Infallible>(route::answer(&shared, peer, last, request).await) }
    });
    let mut http = http1::Builder::new();
    http.timer(TokioTimer::new())
        .header_read_timeout(head)
        .max_headers(MAX_HEADERS)
        .max_buf_size(MAX_HEAD_BYTES);
    let io = TokioIo::new(Stall::new(stream, idle));
    if let Err(error) = watcher.watch(http.serve_connection(io, service)).await {
        tracing::debug!("HTTP connection from {peer} ended: {error}");
    }
}

/// Serves a connection after its TLS handshake, which must end within the
/// time a request's head has.
async fn secured(
    stream: TcpStream,
    peer: IpAddr,
    tls: &Tls,
    shared: Arc<Shared>,
    watcher: Watcher,
) {
    let deadline = shared.settings.header_timeout;
    match tokio::time::timeout(deadline, tls.acceptor().accept(stream)).await {
        Ok(Ok(stream)) => serve(stream, peer, shared, watcher).await,
        Ok(Err(error)) => tracing::debug!("HTTPS handshake with {peer} failed: {error}"),
        Err(_) => tracing::debug!("HTTPS handshake with {peer} timed out"),
    }
}

/// Takes `listener`'s connections, through `tls` when given, until the
/// server stops, and then closes it. Gives back what tells the open
/// connections to finish.
pub(super) async fn run(
    listener: TcpListener,
    tls: Option<Arc<Tls>>,
    shared: Arc<Shared>,
    slots: Arc<Semaphore>,
    mut stopping: watch::Receiver<bool>,
) -> GracefulShutdown {
    let graceful = GracefulShutdown::new();
    let mut stopped = Box::pin(async move {
        // A server that is gone has stopped as well.
        let _stopped = stopping.wait_for(|stopping| *stopping).await;
    });
    loop {
        // At the limit the listener waits for a connection to close
        // before it takes the next.
        let free = Arc::clone(&slots).acquire_owned();
        let Some(Ok(slot)) = until(free, stopped.as_mut()).await else {
            break;
        };
        shared.counts.waits();
        let accepted = until(listener.accept(), stopped.as_mut()).await;
        shared.counts.waited();
        let Some(accepted) = accepted else {
            break;
        };
        let Ok((stream, peer)) = accepted else {
            if until(tokio::time::sleep(ACCEPT_PAUSE), stopped.as_mut())
                .await
                .is_none()
            {
                break;
            }
            continue;
        };
        // Small answers should leave at once.
        if stream.set_nodelay(true).is_err() {
            continue;
        }
        shared.counts.took();
        let (peer, shared, watcher) = (peer.ip(), Arc::clone(&shared), graceful.watcher());
        if let Some(tls) = tls.clone() {
            tokio::spawn(async move {
                secured(stream, peer, &tls, shared, watcher).await;
                drop(slot);
            });
        } else {
            tokio::spawn(async move {
                serve(stream, peer, shared, watcher).await;
                drop(slot);
            });
        }
    }
    graceful
}
