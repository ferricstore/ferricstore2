//! Single-task duplex connection driver for both plain TCP and TLS: owns the
//! stream directly without `into_split()` / `tokio::io::split` or a second
//! writer task, writes plain TCP multi-frame bursts via `write_vectored` (and
//! coalesces TLS multi-frame bursts to avoid `rustls::write_vectored`
//! allocations), and explicitly drives `poll_flush` so buffered TLS ciphertext
//! never stalls under kernel write backpressure.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll, Waker};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::sync::watch;
use tokio::time::{Instant as TokioInstant, Sleep};
use tokio_rustls::server::TlsStream;
use wf_application::commands::queue::{BatchOp, ServiceError};

use crate::frame::Header;

use super::super::budget::{ConnBudget, Permits};
use super::super::dispatch::{Context, Negotiated};
use super::coalesce::try_dispatch_coalesced;
use super::reader::{BodyRef, FrameBuf};
use super::{FrameAction, Orders, Outgoing, ReplyTo, dispatch_frame, wait_closed};

mod out;
mod read;
#[cfg(test)]
mod tests;

use out::{OutResult, TlsOut};
use read::{ReadOutcome, ReadStage};

type ClosedFut = Pin<Box<dyn Future<Output = ()> + Send>>;

struct ClosedWait {
    fut: ClosedFut,
    waker: Option<Waker>,
}

/// Stream capabilities distinguishing plain TCP (vectored writes, no internal
/// write queue) from TLS (`rustls` `wants_write`, coalesced single write).
pub(super) trait DuplexStream: AsyncRead + AsyncWrite + Unpin + Send + 'static {
    fn wants_write(&self) -> bool {
        false
    }

    fn prefers_vectored(&self) -> bool {
        false
    }
}

impl DuplexStream for TcpStream {
    fn prefers_vectored(&self) -> bool {
        self.is_write_vectored()
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> DuplexStream for TlsStream<S> {
    fn wants_write(&self) -> bool {
        self.get_ref().1.wants_write()
    }
}

#[cfg(test)]
impl DuplexStream for tokio::io::DuplexStream {
    fn prefers_vectored(&self) -> bool {
        true
    }
}

/// Maximum complete already-buffered frames dispatched in one read burst before
/// flushing ready replies, letting pipelined mixed/synchronous bursts coalesce
/// into one `write_vectored` call or TLS record without starving backpressure.
const MAX_BURST_DISPATCH: usize = 32;

enum Step {
    Exit,
    Auth(Result<(Vec<u8>, Vec<u8>), ServiceError>, ReplyTo),
}

struct DuplexConn<S> {
    stream: S,
    context: Context,
    budget: Arc<ConnBudget>,
    outgoing: Option<UnboundedSender<Outgoing>>,
    closed: Box<ClosedWait>,
    frames: FrameBuf,
    orders: Orders,
    negotiated: Negotiated,
    batch_ops: Vec<BatchOp>,
    out: TlsOut,
    stage: ReadStage,
    frame_sleep: Option<Pin<Box<Sleep>>>,
    last_session_check: TokioInstant,
    idle_waits: (Duration, Duration),
    frame_timeout: Duration,
}

impl<S: DuplexStream> DuplexConn<S> {
    fn new(stream: S, context: Context, auth_watch: Option<watch::Receiver<u64>>) -> Self {
        let (outgoing, replies) = unbounded_channel();
        let budget = ConnBudget::new(
            context.info.in_flight,
            context.info.connections,
            Arc::clone(&context.node),
        );
        let closed = Box::new(ClosedWait {
            fut: Box::pin(wait_closed(budget.closing())),
            waker: None,
        });
        let idle_waits = FrameBuf::idle_waits(context.info.connections.idle_timeout);
        let frame_timeout = context.info.connections.frame_timeout;
        let out = TlsOut::new(
            replies,
            context.info.connections.send_timeout,
            context.stop.clone(),
        );
        let frames = FrameBuf::new(auth_watch);
        let last_session_check = frames.last_activity();
        Self {
            stream,
            context,
            budget,
            outgoing: Some(outgoing),
            closed,
            frames,
            orders: Orders::default(),
            negotiated: Negotiated::default(),
            batch_ops: Vec::new(),
            out,
            stage: ReadStage::Idle,
            frame_sleep: None,
            last_session_check,
            idle_waits,
            frame_timeout,
        }
    }

    fn enter_eof(&mut self) {
        if matches!(self.stage, ReadStage::Eof) {
            return;
        }
        self.stage = ReadStage::Eof;
        if let Some(subscriptions) = self.context.subscriptions.take() {
            subscriptions.cancel_all();
        }
        self.context.closed.cancel();
        self.outgoing = None;
    }

    fn frame_deadline(&self) -> TokioInstant {
        TokioInstant::now()
            .checked_add(self.frame_timeout)
            .unwrap_or_else(TokioInstant::now)
    }

    fn poll_frame_deadline(&mut self, deadline: TokioInstant, cx: &mut TaskContext<'_>) -> bool {
        if let Some(sleep) = self.frame_sleep.as_mut() {
            if sleep.deadline() != deadline || sleep.is_elapsed() {
                sleep.as_mut().reset(deadline);
            }
        } else {
            self.frame_sleep = Some(Box::pin(tokio::time::sleep_until(deadline)));
        }
        self.frame_sleep
            .as_mut()
            .is_some_and(|sleep| sleep.as_mut().poll(cx).is_ready())
    }

    fn dispatch_ready(
        &mut self,
        header: Header,
        body_ref: BodyRef,
        permits: Permits,
    ) -> ReadOutcome {
        let Some(outgoing) = self.outgoing.as_ref() else {
            self.frames.release_body(body_ref);
            return ReadOutcome::Exit;
        };
        let reply = ReplyTo {
            outgoing: outgoing.clone(),
            header,
            order: self.orders.next(header.lane),
            permits,
        };
        let Some((header, body_ref, reply)) = try_dispatch_coalesced(
            &mut self.context,
            &mut self.negotiated,
            &mut self.frames,
            (&self.budget, outgoing, &mut self.orders),
            (header, body_ref, reply),
            &mut self.batch_ops,
        ) else {
            return ReadOutcome::Progress;
        };
        match dispatch_frame(
            &mut self.context,
            &mut self.negotiated,
            &mut self.frames,
            (outgoing, &self.budget),
            (&header, body_ref, reply),
        ) {
            FrameAction::Continue => ReadOutcome::Progress,
            FrameAction::Quit => {
                self.enter_eof();
                ReadOutcome::Progress
            }
            FrameAction::Auth(credentials, reply) => ReadOutcome::Auth(credentials, reply),
        }
    }

    fn poll_closed(&mut self, cx: &mut TaskContext<'_>) -> bool {
        if self.budget.is_closing() {
            return true;
        }
        if self
            .closed
            .waker
            .as_ref()
            .is_some_and(|w| w.will_wake(cx.waker()))
        {
            return false;
        }
        if self.closed.fut.as_mut().poll(cx).is_ready() {
            return true;
        }
        self.closed.waker = Some(cx.waker().clone());
        false
    }

    fn poll_buffered_burst(&mut self, cx: &mut TaskContext<'_>) -> Option<Step> {
        let mut dispatched = 1_usize;
        while dispatched < MAX_BURST_DISPATCH
            && !self.out.has_pending()
            && !self.stream.wants_write()
            && !self.budget.is_closing()
            && matches!(self.stage, ReadStage::Idle)
            && self.frames.peek_complete_buffered().is_some()
        {
            match self.poll_read_stage(cx) {
                ReadOutcome::Progress => dispatched = dispatched.saturating_add(1),
                ReadOutcome::Exit => return Some(Step::Exit),
                ReadOutcome::Auth(credentials, reply) => {
                    return Some(Step::Auth(credentials, reply));
                }
                ReadOutcome::Pending => break,
            }
        }
        None
    }

    fn poll_read_step(&mut self, cx: &mut TaskContext<'_>) -> Option<Poll<Step>> {
        let had_wants_write = self.stream.wants_write();
        match self.poll_read_stage(cx) {
            ReadOutcome::Progress => self.poll_buffered_burst(cx).map(Poll::Ready),
            ReadOutcome::Exit => Some(Poll::Ready(Step::Exit)),
            ReadOutcome::Auth(credentials, reply) => {
                Some(Poll::Ready(Step::Auth(credentials, reply)))
            }
            ReadOutcome::Pending if !had_wants_write && self.stream.wants_write() => None,
            ReadOutcome::Pending => Some(Poll::Pending),
        }
    }

    fn poll_step(&mut self, cx: &mut TaskContext<'_>) -> Poll<Step> {
        loop {
            if self.poll_closed(cx) {
                return Poll::Ready(Step::Exit);
            }
            let drain_eof = matches!(self.stage, ReadStage::Eof);
            match self
                .out
                .poll_drive(&mut self.stream, &self.budget, drain_eof, cx)
            {
                Poll::Ready(OutResult::Broken) => {
                    self.budget.close();
                    return Poll::Ready(Step::Exit);
                }
                Poll::Ready(OutResult::Finished) => return Poll::Ready(Step::Exit),
                Poll::Pending => {}
            }
            if matches!(self.stage, ReadStage::Eof) {
                return Poll::Pending;
            }
            if let Some(done) = self.poll_read_step(cx) {
                return done;
            }
        }
    }

    fn poll_flush_pending(&mut self, cx: &mut TaskContext<'_>) -> Poll<bool> {
        if self.poll_closed(cx) {
            return Poll::Ready(false);
        }
        if !self.out.has_pending() && !self.stream.wants_write() {
            return Poll::Ready(true);
        }
        match self
            .out
            .poll_drive(&mut self.stream, &self.budget, false, cx)
        {
            Poll::Ready(OutResult::Broken) => {
                self.budget.close();
                Poll::Ready(false)
            }
            Poll::Ready(OutResult::Finished) => Poll::Ready(true),
            Poll::Pending if !self.out.has_pending() && !self.stream.wants_write() => {
                Poll::Ready(true)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Runs any [`DuplexStream`] connection in one duplex task without splitting.
pub(super) async fn run_stream<S: DuplexStream>(
    mut stream: S,
    context: Context,
    auth_watch: Option<watch::Receiver<u64>>,
) {
    let auth_required = context.session.auth_pending();
    let protected = context.info.clients.protected_mode;
    if super::super::auth::protected_refuses(protected, context.peer, auth_required) {
        tracing::debug!("client {} refused: protected mode", context.peer);
        if let Some(out) = super::super::refusal(super::super::auth::PROTECTED) {
            let _sent = async {
                stream.write_all(&out).await?;
                stream.flush().await
            }
            .await;
        }
        return;
    }
    let mut conn = DuplexConn::new(stream, context, auth_watch);
    loop {
        match std::future::poll_fn(|cx| conn.poll_step(cx)).await {
            Step::Exit => break,
            Step::Auth(credentials, reply) => {
                if !std::future::poll_fn(|cx| conn.poll_flush_pending(cx)).await {
                    break;
                }
                Box::pin(super::super::auth::authenticate(
                    &mut conn.context,
                    credentials,
                    reply,
                ))
                .await;
            }
        }
    }
    conn.enter_eof();
}

/// Runs a plain TCP connection in one duplex task without `into_split`.
pub(in super::super) async fn run_plain(
    stream: TcpStream,
    context: Context,
    auth_watch: Option<watch::Receiver<u64>>,
) {
    run_stream(stream, context, auth_watch).await;
}

/// Runs a TLS connection in one duplex task without `tokio::io::split`.
pub(in super::super) async fn run_tls<S>(
    stream: TlsStream<S>,
    context: Context,
    auth_watch: Option<watch::Receiver<u64>>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    run_stream(stream, context, auth_watch).await;
}
