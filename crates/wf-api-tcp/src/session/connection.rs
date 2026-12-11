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
use wf_application::commands::queue::BatchOp;

use crate::frame::{Header, Opcode};

use super::Connections;
use super::budget::{ConnBudget, Permits};
use super::dispatch::{self, Context, Negotiated, Next};

mod reader;
mod reply;
mod writer;

use reader::FrameReader;
pub(super) use reply::{Outgoing, ReplyTo, send_push_frame};
use writer::write_loop;

/// The most of a body read ahead of its bytes arriving.
const BODY_CHUNK: usize = 64 * 1024;
/// Most consecutive buffered write-batch frames coalesced into one shard wake.
const MAX_COALESCED_FRAMES: usize = 16;
/// How often a connection waiting for its next frame checks that its
/// session still holds (ADR-030): a session whose user's credentials
/// changed, or whose user was removed, closes within this, idle or with a
/// claim waiting, as Elixir pushes the close.
const SESSION_CHECK: Duration = Duration::from_secs(1);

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

/// Inline lane slots covering lane 0 plus the 16 default shard lanes `1..=16`.
const INLINE_LANES: usize = 17;

/// Per-lane sequence counter with a hash-free fast path for lanes `0..=16`.
#[derive(Default)]
struct Orders {
    inline: [u64; INLINE_LANES],
    other: HashMap<u32, u64>,
}

impl Orders {
    fn next(&mut self, lane: u32) -> u64 {
        let next = usize::try_from(lane)
            .ok()
            .and_then(|slot| self.inline.get_mut(slot))
            .unwrap_or_else(|| self.other.entry(lane).or_insert(0));
        let order = *next;
        *next = next.saturating_add(1);
        order
    }
}

async fn wait_closed(mut closing: watch::Receiver<bool>) {
    let _closed = closing.wait_for(|closing| *closing).await;
}

fn session_allows(context: &mut Context, length: usize) -> bool {
    context.service.current(&mut context.session)
        && !(context.session.auth_pending()
            && length > super::auth::UNAUTHENTICATED_MAX_FRAME_BYTES)
}

/// Reads and admits the next frame, taking a synchronous fast path when the
/// complete header and body are already sitting in `frames`.
async fn read_admitted<R: AsyncRead + Unpin>(
    context: &mut Context,
    frames: &mut FrameReader<R>,
    budget: &Arc<ConnBudget>,
    guards: Connections,
    closed: &mut Pin<Box<impl Future<Output = ()>>>,
    auth_watch: Option<&mut watch::Receiver<u64>>,
) -> Option<(Header, reader::BodyRef, Permits)> {
    if let Some(peeked) = frames.peek_complete_buffered() {
        let (header, length) = peeked.ok()?;
        if !session_allows(context, length) {
            return None;
        }
        let permits = if let Some(permits) = budget.try_admit(length) {
            permits
        } else {
            unless_closing_pinned(budget.admit(length), closed.as_mut()).await??
        };
        let body_ref = frames.take_complete_buffered(length);
        return Some((header, body_ref, permits));
    }
    let header = frames
        .read_header(
            (guards.idle_timeout, guards.frame_timeout),
            budget,
            &mut || context.service.current(&mut context.session),
            closed,
            auth_watch,
        )
        .await?;
    let length = usize::try_from(header.body_len).ok()?;
    if !session_allows(context, length) {
        return None;
    }
    let permits = if let Some(permits) = budget.try_admit(length) {
        permits
    } else {
        unless_closing_pinned(budget.admit(length), closed.as_mut()).await??
    };
    let body_ref = frames.read_body(length, guards.frame_timeout).await?;
    Some((header, body_ref, permits))
}

/// Coalesces consecutive buffered compact write batches (`CreateMany` /
/// `CompleteMany`) into one `dispatch_batch` call so each touched shard is
/// unparked once across the whole buffered burst.
fn dispatch_coalesced_burst<R: AsyncRead + Unpin>(
    context: &mut Context,
    negotiated: Negotiated,
    frames: &mut FrameReader<R>,
    (budget, outgoing, orders, closing): (
        &Arc<ConnBudget>,
        &UnboundedSender<Outgoing>,
        &mut Orders,
        &watch::Receiver<bool>,
    ),
    first: (Header, reader::BodyRef, ReplyTo),
    ops: &mut Vec<BatchOp>,
) {
    let (header, body_ref, reply) = first;
    dispatch::push_batchable(
        context,
        negotiated,
        &header,
        frames.body_slice(&body_ref),
        reply,
        ops,
    );
    frames.release_body(body_ref);
    let mut taken = 1_usize;
    while taken < MAX_COALESCED_FRAMES && !*closing.borrow() {
        let Some(Ok((next_header, length))) = frames.peek_complete_buffered() else {
            break;
        };
        if !dispatch::is_batchable_write(&next_header) || !session_allows(context, length) {
            break;
        }
        let Some(permits) = budget.try_admit(length) else {
            break;
        };
        let next_body = frames.take_complete_buffered(length);
        let next_reply = ReplyTo {
            outgoing: outgoing.clone(),
            header: next_header,
            order: orders.next(next_header.lane),
            permits,
        };
        dispatch::push_batchable(
            context,
            negotiated,
            &next_header,
            frames.body_slice(&next_body),
            next_reply,
            ops,
        );
        frames.release_body(next_body);
        taken = taken.saturating_add(1);
    }
    if !ops.is_empty() {
        context.service.dispatch_batch(ops);
    }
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
pub(super) async fn run<R, W>(
    reader: R,
    mut writer: W,
    mut context: Context,
    mut auth_watch: Option<watch::Receiver<u64>>,
) where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let auth_required = context.session.auth_pending();
    let protected = context.info.clients.protected_mode;
    if super::auth::protected_refuses(protected, context.peer, auth_required) {
        tracing::debug!("client {} refused: protected mode", context.peer);
        if let Some(out) = super::refusal(super::auth::PROTECTED) {
            let _sent = writer.write_all(&out).await;
        }
        return;
    }
    let guards: Connections = context.info.connections;
    let (outgoing, replies) = unbounded_channel();
    let budget = ConnBudget::new(context.info.in_flight, guards, Arc::clone(&context.node));
    let subscriptions = super::push::Registry::new(outgoing.clone(), Arc::clone(&budget));
    context.subscriptions = Some(Arc::clone(&subscriptions));
    let writer = tokio::spawn(write_loop(
        writer,
        replies,
        (guards.send_timeout, Arc::clone(&budget)),
        context.stop.clone(),
    ));
    let closing_check = budget.closing();
    let mut closed = Box::pin(wait_closed(budget.closing()));
    let mut frames = FrameReader::new(reader);
    let mut orders = Orders::default();
    let mut negotiated = Negotiated::default();
    let mut batch_ops: Vec<BatchOp> = Vec::with_capacity(MAX_COALESCED_FRAMES);
    loop {
        if *closing_check.borrow() {
            break;
        }
        let Some((header, body_ref, permits)) = read_admitted(
            &mut context,
            &mut frames,
            &budget,
            guards,
            &mut closed,
            auth_watch.as_mut(),
        )
        .await
        else {
            break;
        };
        let reply = ReplyTo {
            outgoing: outgoing.clone(),
            header,
            order: orders.next(header.lane),
            permits,
        };
        if dispatch::is_batchable_write(&header) && frames.peek_complete_buffered().is_some() {
            dispatch_coalesced_burst(
                &mut context,
                negotiated,
                &mut frames,
                (&budget, &outgoing, &mut orders, &closing_check),
                (header, body_ref, reply),
                &mut batch_ops,
            );
            continue;
        }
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
    subscriptions.cancel_all();
    context.subscriptions = None;
    drop(subscriptions);
    context.closed.cancel();
    drop(outgoing);
    let _finished = writer.await;
}
