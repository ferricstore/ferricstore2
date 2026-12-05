//! One connection: a reader loop and a writer task.
//!
//! Every request gets the next order number on its lane. Replies arrive at
//! the writer in any order; it holds each one until the replies before it on
//! the same lane have gone, then writes everything ready in one call. A bad
//! frame header closes the connection, since the stream cannot be resynced.
//! Each request holds permits for itself and its body's bytes, on its
//! connection and on the node, until its reply is written; with none left,
//! the reader waits (ADR-017). A frame must finish within the frame deadline
//! once it started (audit gap G66). As Elixir's listener does, a connection
//! with nothing in flight that sends nothing for the idle timeout is closed,
//! as is one whose client does not take a write within the send timeout, or
//! whose replies waiting would pass its outbound limit or the node's
//! (`budget`); a reply over the response limit is answered with a bad
//! request.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tokio::time::timeout;
use wf_application::commands::queue::ServiceError;

use crate::frame::{FLAG_NO_REPLY, HEADER_LEN, Header};

use super::budget::{Charge, Node, Outbound};
use super::dispatch::{self, Context, Negotiated, Next};
use super::{Connections, InFlight};

/// The most of a body read ahead of its bytes arriving.
const BODY_CHUNK: usize = 64 * 1024;
/// The bad request a reply over the response limit becomes, in Elixir's
/// words.
const RESPONSE_LIMIT: &str = "ERR native response byte limit exceeded";

/// A request's share of its connection's and the node's in-flight limits,
/// given back when its reply is written or dropped.
pub(super) struct Permits {
    _request: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
    _node: OwnedSemaphorePermit,
}

/// A reply frame, or an empty frame for a request that wants no reply.
pub(super) struct Outgoing {
    lane: u32,
    order: u64,
    frame: Vec<u8>,
    held: (Permits, Charge),
}

/// Where one request's reply goes.
pub(super) struct ReplyTo {
    outgoing: UnboundedSender<Outgoing>,
    header: Header,
    order: u64,
    permits: Permits,
    outbound: Arc<Outbound>,
    max_response: u32,
}

impl ReplyTo {
    /// Sends the reply frame: a body over the response limit becomes a bad
    /// request, one too large for a frame an error, and a reply that would
    /// pass the connection's or the node's outbound limit closes the
    /// connection instead.
    pub(super) fn send(self, flags: u8, body: &[u8]) {
        let mut frame = Vec::new();
        if self.header.flags & FLAG_NO_REPLY == 0 {
            let over = u32::try_from(body.len()).map_or(true, |len| len > self.max_response);
            let refused = over.then(|| {
                crate::response::service_error(&ServiceError::BadRequest(RESPONSE_LIMIT.to_owned()))
                    .unwrap_or_default()
            });
            let (flags, body) = refused
                .as_deref()
                .map_or((flags, body), |refused| (0, refused));
            frame = encoded(&self.header, flags, body);
        }
        let bytes = u64::try_from(frame.len()).unwrap_or(u64::MAX);
        let Some(charge) = self.outbound.charge(bytes) else {
            return;
        };
        // The writer is gone only when the connection closed.
        let _closed = self.outgoing.send(Outgoing {
            lane: self.header.lane,
            order: self.order,
            frame,
            held: (self.permits, charge),
        });
    }
}

/// The reply frame of `body` to `header`, or an error frame when it is
/// too long for one.
fn encoded(header: &Header, flags: u8, body: &[u8]) -> Vec<u8> {
    let mut frame = Vec::new();
    if header.encode_response(flags, body, &mut frame).is_ok() {
        return frame;
    }
    frame.clear();
    let error = crate::response::error(
        crate::response::STATUS_ERROR,
        "ERR reply exceeds the frame limit",
    )
    .unwrap_or_default();
    if header.encode_response(0, &error, &mut frame).is_err() {
        frame.clear();
    }
    frame
}

/// Runs `work` until it ends; `None` once the connection is set closing
/// first.
async fn unless_closing<F: Future>(
    work: F,
    closing: &mut watch::Receiver<bool>,
) -> Option<F::Output> {
    let mut work = Box::pin(work);
    let mut closed = Box::pin(closing.wait_for(|closing| *closing));
    std::future::poll_fn(|context| {
        if let Poll::Ready(output) = work.as_mut().poll(context) {
            return Poll::Ready(Some(output));
        }
        if closed.as_mut().poll(context).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

#[derive(Default)]
struct Lane {
    next: u64,
    held: BTreeMap<u64, (Vec<u8>, (Permits, Charge))>,
}

/// Writes replies in lane order until the connection closes, a write is
/// not taken within `send_timeout`, or the connection is set closing.
async fn write_loop<W: AsyncWrite + Unpin>(
    mut writer: W,
    mut replies: UnboundedReceiver<Outgoing>,
    (send_timeout, outbound): (Duration, Arc<Outbound>),
) {
    let mut closing = outbound.closing();
    let mut lanes: HashMap<u32, Lane> = HashMap::new();
    let mut buffer = Vec::new();
    let mut written: Vec<(Permits, Charge)> = Vec::new();
    loop {
        let Some(Some(first)) = unless_closing(async { replies.recv().await }, &mut closing).await
        else {
            return;
        };
        let mut ready = vec![first];
        while let Ok(more) = replies.try_recv() {
            ready.push(more);
        }
        for outgoing in ready {
            let lane = lanes.entry(outgoing.lane).or_default();
            lane.held
                .insert(outgoing.order, (outgoing.frame, outgoing.held));
            while let Some((frame, held)) = lane.held.remove(&lane.next) {
                buffer.extend_from_slice(&frame);
                written.push(held);
                lane.next = lane.next.saturating_add(1);
            }
        }
        if !buffer.is_empty() {
            if !matches!(
                timeout(send_timeout, writer.write_all(&buffer)).await,
                Ok(Ok(()))
            ) {
                outbound.close();
                return;
            }
            buffer.clear();
        }
        // The replies left: their requests' permits go back to the reader,
        // their bytes to the outbound limits.
        written.clear();
    }
}

/// The connection's in-flight limits, and its share of the node's, as
/// permits.
struct Limits {
    requests: Arc<Semaphore>,
    max_requests: usize,
    bytes: Arc<Semaphore>,
    max_bytes: u32,
    node: Arc<Node>,
}

impl Limits {
    fn new(limit: InFlight, node: Arc<Node>) -> Self {
        let max_requests = usize::try_from(limit.requests.max(1)).unwrap_or(1);
        let permits =
            |count: u32| Arc::new(Semaphore::new(usize::try_from(count.max(1)).unwrap_or(1)));
        Self {
            requests: Arc::new(Semaphore::new(max_requests)),
            max_requests,
            bytes: permits(limit.bytes),
            max_bytes: limit.bytes.max(1),
            node,
        }
    }

    /// Whether no request is in flight.
    fn idle(&self) -> bool {
        self.requests.available_permits() == self.max_requests
    }

    /// Waits for room for one request with a body of `length` bytes; a body
    /// over a byte limit waits for all of it.
    async fn admit(&self, length: usize) -> Option<Permits> {
        let request = Arc::clone(&self.requests).acquire_owned().await.ok()?;
        let length = u32::try_from(length).unwrap_or(u32::MAX);
        let bytes = Arc::clone(&self.bytes)
            .acquire_many_owned(length.clamp(1, self.max_bytes))
            .await
            .ok()?;
        let node = Arc::clone(&self.node.inbound)
            .acquire_many_owned(length.clamp(1, self.node.max_inbound))
            .await
            .ok()?;
        Some(Permits {
            _request: request,
            _bytes: bytes,
            _node: node,
        })
    }
}

/// How often a connection waiting for its next frame checks that its
/// session still holds (ADR-030): a session whose user's credentials
/// changed, or whose user was removed, closes within this, idle or with a
/// claim waiting, as Elixir pushes the close.
const SESSION_CHECK: Duration = Duration::from_secs(1);

/// Reads the first byte of the next frame: false once the client closed,
/// sent nothing for `idle` with nothing in flight, or `holds` says its
/// session no longer does.
async fn first_byte<R: AsyncRead + Unpin>(
    reader: &mut R,
    first: &mut u8,
    (idle, limits): (Duration, &Limits),
    holds: &mut impl FnMut() -> bool,
) -> bool {
    let mut waited = Duration::ZERO;
    loop {
        let tick = SESSION_CHECK
            .min(idle.saturating_sub(waited))
            .max(Duration::from_millis(1));
        if let Ok(read) = timeout(tick, reader.read_exact(std::slice::from_mut(first))).await {
            return read.is_ok();
        }
        if !holds() {
            return false;
        }
        waited = waited.saturating_add(tick);
        if waited >= idle {
            if limits.idle() {
                return false;
            }
            waited = Duration::ZERO;
        }
    }
}

/// Runs one connection, read from `reader` and written to `writer` (a TCP
/// socket's halves, or a TLS stream's), until the client closes it, sends
/// `QUIT` or sends a frame that is not FSNP, or a limit closes it.
pub(super) async fn run<R, W>(mut reader: R, mut writer: W, mut context: Context)
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
{
    // Protected mode turns clients on other hosts away while no user has a
    // password (ADR-030).
    let auth_required = context.session.auth_pending();
    let protected = context.info.clients.protected_mode;
    if super::auth::protected_refuses(protected, context.peer, auth_required) {
        tracing::debug!("client {} refused: protected mode", context.peer);
        if let Some(out) = super::refusal(super::auth::PROTECTED) {
            // The connection closes either way.
            let _sent = writer.write_all(&out).await;
        }
        return;
    }
    let guards: Connections = context.info.connections;
    let (outgoing, replies) = unbounded_channel();
    let outbound = Outbound::new(guards.max_outbound_bytes, Arc::clone(&context.node));
    let writer = tokio::spawn(write_loop(
        writer,
        replies,
        (guards.send_timeout, Arc::clone(&outbound)),
    ));
    let mut closing = outbound.closing();
    let mut orders: HashMap<u32, u64> = HashMap::new();
    let mut negotiated = Negotiated::default();
    let limits = Limits::new(context.info.in_flight, Arc::clone(&context.node));
    loop {
        let mut header = [0_u8; HEADER_LEN];
        // The first byte may take as long as the client likes while a
        // request is in flight, the idle timeout otherwise; the rest of
        // the header must follow within the frame deadline.
        let Some((first, rest)) = header.split_first_mut() else {
            break;
        };
        let started = unless_closing(
            first_byte(
                &mut reader,
                first,
                (guards.idle_timeout, &limits),
                &mut || context.service.current(&mut context.session),
            ),
            &mut closing,
        )
        .await;
        if started != Some(true)
            || !matches!(
                timeout(guards.frame_timeout, reader.read_exact(rest)).await,
                Ok(Ok(_))
            )
        {
            break;
        }
        let Ok(header) = Header::parse_request(header) else {
            break;
        };
        let Ok(length) = usize::try_from(header.body_len) else {
            break;
        };
        // A session whose user's credentials changed or that was removed
        // ends, as Elixir closes it; before authentication a frame is
        // small: the handshake or `AUTH` (ADR-030).
        if !context.service.current(&mut context.session)
            || (context.session.auth_pending()
                && length > super::auth::UNAUTHENTICATED_MAX_FRAME_BYTES)
        {
            break;
        }
        let Some(Some(permits)) = unless_closing(limits.admit(length), &mut closing).await else {
            break;
        };
        // Once admitted, the body must arrive within the deadline; it is
        // read as it comes, not into a buffer of its declared length.
        let mut body = Vec::with_capacity(length.min(BODY_CHUNK));
        let mut taken = (&mut reader).take(u64::from(header.body_len));
        let read = timeout(guards.frame_timeout, taken.read_to_end(&mut body)).await;
        if !matches!(read, Ok(Ok(read)) if read == length) {
            break;
        }
        let next = orders.entry(header.lane).or_insert(0);
        let order = *next;
        *next = next.saturating_add(1);
        let reply = ReplyTo {
            outgoing: outgoing.clone(),
            header,
            order,
            permits,
            outbound: Arc::clone(&outbound),
            max_response: guards.max_response_bytes,
        };
        if let Some(credentials) = super::auth::credentials(&header, &body) {
            super::auth::authenticate(&mut context, credentials, reply).await;
            continue;
        }
        if dispatch::handle(&context, &mut negotiated, &header, &body, reply) == Next::Quit {
            break;
        }
    }
    context.closed.cancel();
    drop(outgoing);
    // The writer finishes once every pending reply has been sent or dropped;
    // waiting claims give theirs up once they see the cancellation.
    let _finished = writer.await;
}
