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

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::sync::watch;
use wf_application::commands::queue::ServiceError;

use crate::frame::{FLAG_NO_REPLY, HEADER_LEN, Header, Opcode};
use crate::response::ReplyTooLong;

use super::Connections;
use super::budget::{Charge, Limits, Outbound, Permits};
use super::dispatch::{self, Context, Negotiated, Next};

mod reader;
mod writer;

use reader::FrameReader;
use writer::write_loop;

/// The most of a body read ahead of its bytes arriving.
const BODY_CHUNK: usize = 64 * 1024;
/// The bad request a reply over the response limit becomes, in Elixir's
/// words.
const RESPONSE_LIMIT: &str = "ERR native response byte limit exceeded";
/// How often a connection waiting for its next frame checks that its
/// session still holds (ADR-030): a session whose user's credentials
/// changed, or whose user was removed, closes within this, idle or with a
/// claim waiting, as Elixir pushes the close.
const SESSION_CHECK: Duration = Duration::from_secs(1);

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
            if over {
                frame = bad_request_frame(&self.header, RESPONSE_LIMIT);
            } else {
                frame = encoded(&self.header, flags, body);
            }
        }
        self.finish(frame);
    }

    /// Encodes a reply body directly into a single framed `Vec<u8>` (with the
    /// 24-byte header patched in place), avoiding an intermediate body copy.
    pub(super) fn send_with(
        self,
        flags: u8,
        encode: impl FnOnce(&mut Vec<u8>) -> Result<(), ReplyTooLong>,
    ) {
        let mut frame = Vec::new();
        if self.header.flags & FLAG_NO_REPLY == 0 {
            frame.extend_from_slice(&[0_u8; HEADER_LEN]);
            let encoded = encode(&mut frame);
            let body_len = frame.len().saturating_sub(HEADER_LEN);
            let over = u32::try_from(body_len).map_or(true, |len| len > self.max_response);
            if encoded.is_err() {
                frame = error_frame(&self.header, "ERR reply exceeds the frame limit");
            } else if over {
                frame = bad_request_frame(&self.header, RESPONSE_LIMIT);
            } else if let Ok(len) = u32::try_from(body_len)
                && let Some(slot) = frame.get_mut(..HEADER_LEN)
            {
                slot.copy_from_slice(&self.header.response_header(flags, len));
            } else {
                frame = error_frame(&self.header, "ERR reply exceeds the frame limit");
            }
        }
        self.finish(frame);
    }

    fn finish(self, frame: Vec<u8>) {
        let bytes = u64::try_from(frame.len()).unwrap_or(u64::MAX);
        let Some(charge) = self.outbound.charge_owned(bytes) else {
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

fn bad_request_frame(header: &Header, message: &str) -> Vec<u8> {
    let mut frame = Vec::new();
    frame.extend_from_slice(&[0_u8; HEADER_LEN]);
    if crate::response::service_error_into(
        &ServiceError::BadRequest(message.to_owned()),
        &mut frame,
    )
    .is_ok()
        && let Ok(len) = u32::try_from(frame.len().saturating_sub(HEADER_LEN))
        && let Some(slot) = frame.get_mut(..HEADER_LEN)
    {
        slot.copy_from_slice(&header.response_header(0, len));
        return frame;
    }
    Vec::new()
}

fn error_frame(header: &Header, message: &str) -> Vec<u8> {
    let mut frame = Vec::new();
    frame.extend_from_slice(&[0_u8; HEADER_LEN]);
    if crate::response::refusal_into(crate::response::STATUS_ERROR, "error", message, &mut frame)
        .is_ok()
        && let Ok(len) = u32::try_from(frame.len().saturating_sub(HEADER_LEN))
        && let Some(slot) = frame.get_mut(..HEADER_LEN)
    {
        slot.copy_from_slice(&header.response_header(0, len));
        return frame;
    }
    Vec::new()
}

/// The reply frame of `body` to `header`, or an error frame when it is
/// too long for one.
fn encoded(header: &Header, flags: u8, body: &[u8]) -> Vec<u8> {
    let mut frame = Vec::new();
    if header.encode_response(flags, body, &mut frame).is_ok() {
        return frame;
    }
    error_frame(header, "ERR reply exceeds the frame limit")
}

/// Runs `work` until it ends; `None` once the hoisted `closed` future resolves
/// first.
pub(super) async fn unless_closing_pinned<F: Future>(
    work: F,
    mut closed: Pin<&mut impl Future<Output = ()>>,
) -> Option<F::Output> {
    let mut work = Box::pin(work);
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

/// Per-lane sequence counter with a hash-free fast path for lane 0.
#[derive(Default)]
struct Orders {
    lane0: u64,
    other: HashMap<u32, u64>,
}

impl Orders {
    fn next(&mut self, lane: u32) -> u64 {
        if lane == 0 {
            let order = self.lane0;
            self.lane0 = self.lane0.saturating_add(1);
            order
        } else {
            let next = self.other.entry(lane).or_insert(0);
            let order = *next;
            *next = next.saturating_add(1);
            order
        }
    }
}

async fn wait_closed(mut closing: watch::Receiver<bool>) {
    let _closed = closing.wait_for(|closing| *closing).await;
}

async fn dispatch_frame<R: AsyncRead + Unpin>(
    context: &mut Context,
    negotiated: &mut Negotiated,
    frames: &mut FrameReader<R>,
    header: &Header,
    body_ref: reader::BodyRef,
    reply: ReplyTo,
) -> Next {
    if header.opcode == Opcode::Auth.code() || header.opcode == Opcode::CommandExec.code() {
        match super::auth::inspect(header, frames.body_slice(&body_ref)) {
            super::auth::Inspected::Auth(credentials) => {
                frames.release_body(body_ref);
                super::auth::authenticate(context, credentials, reply).await;
                return Next::Continue;
            }
            super::auth::Inspected::Exec(payload) => {
                frames.release_body(body_ref);
                super::exec::exec_payload(context, &payload, reply);
                return Next::Continue;
            }
            super::auth::Inspected::Other => {}
        }
    }
    let next = dispatch::handle(
        context,
        negotiated,
        header,
        frames.body_slice(&body_ref),
        reply,
    );
    frames.release_body(body_ref);
    next
}

/// Runs one connection, read from `reader` and written to `writer` (a TCP
/// socket's halves, or a TLS stream's), until the client closes it, sends
/// `QUIT` or sends a frame that is not FSNP, or a limit closes it.
pub(super) async fn run<R, W>(reader: R, mut writer: W, mut context: Context)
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
        context.stop.clone(),
    ));
    let closing_check = outbound.closing();
    let mut closed = Box::pin(wait_closed(outbound.closing()));
    let mut frames = FrameReader::new(reader);
    let mut orders = Orders::default();
    let mut negotiated = Negotiated::default();
    let limits = Limits::new(context.info.in_flight, Arc::clone(&context.node));
    loop {
        if *closing_check.borrow() {
            break;
        }
        let Some(header) = frames
            .read_header(
                (guards.idle_timeout, guards.frame_timeout),
                &limits,
                &mut || context.service.current(&mut context.session),
                &mut closed,
            )
            .await
        else {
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
        let permits = if let Some(permits) = limits.try_admit(length) {
            permits
        } else if let Some(Some(permits)) =
            unless_closing_pinned(limits.admit(length), closed.as_mut()).await
        {
            permits
        } else {
            break;
        };
        let Some(body_ref) = frames.read_body(length, guards.frame_timeout).await else {
            break;
        };
        let reply = ReplyTo {
            outgoing: outgoing.clone(),
            header,
            order: orders.next(header.lane),
            permits,
            outbound: Arc::clone(&outbound),
            max_response: guards.max_response_bytes,
        };
        if dispatch_frame(
            &mut context,
            &mut negotiated,
            &mut frames,
            &header,
            body_ref,
            reply,
        )
        .await
            == Next::Quit
        {
            break;
        }
    }
    context.closed.cancel();
    drop(outgoing);
    // The writer finishes once every pending reply has been sent or dropped;
    // waiting claims give theirs up once they see the cancellation.
    let _finished = writer.await;
}
