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

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::{Instant as TokioInstant, Sleep};
use tokio_rustls::server::TlsStream;
use wf_application::commands::queue::BatchOp;

use crate::frame::Header;

use super::super::budget::{ConnBudget, Permits};
use super::super::dispatch::{Context, Negotiated};
use super::super::opening::READ_MEANWHILE;
use super::coalesce::try_dispatch_coalesced;
use super::outbox;
use super::reader::{BodyRef, FrameBuf, Login};
use super::{FrameAction, Orders, ReplyTo, dispatch_frame, login};

mod drive;
mod goodbye;
mod out;
mod read;
#[cfg(test)]
mod tests;

use drive::{Drive, SignIn};
use out::{OutResult, TlsOut};
use read::{ReadOutcome, ReadStage};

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
    /// Boxed, so a connection keeps no room for a sign-in while none is
    /// under way.
    Auth(Box<SignIn>),
}

pub(super) struct DuplexConn<S> {
    stream: S,
    context: Context,
    budget: Arc<ConnBudget>,
    outgoing: Option<outbox::Sender>,
    /// The waker woken once the connection is set closing, and when its
    /// server tells clients to go or the users change.
    close_waker: Option<Waker>,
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
    /// The sign-in under way, which the connection's task goes on with.
    sign_in: Option<Box<SignIn>>,
}

impl<S: DuplexStream> DuplexConn<S> {
    fn new(stream: S, context: Context, auth_watch: Option<watch::Receiver<u64>>) -> Self {
        let (outgoing, replies) = outbox::channel();
        let budget = ConnBudget::new(
            context.info.in_flight,
            context.info.connections,
            Arc::clone(&context.node),
        );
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
            close_waker: None,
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
            sign_in: None,
        }
    }

    /// Reads no request any more, and gives back what was read of one: the
    /// last answers may take a while, and the connection waits for them.
    fn enter_eof(&mut self) {
        if matches!(
            self.stage,
            ReadStage::Eof { .. } | ReadStage::Goodbye { .. }
        ) {
            return;
        }
        self.stage = ReadStage::Eof {
            unread: self.reads_on(),
        };
        self.frames.release_all();
        self.batch_ops = Vec::new();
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

    /// Whether to wait no longer for the rest of a request: its `frame` time
    /// is up, or the session does not hold any more (ADR-062).
    fn poll_given_up(&mut self, frame: Option<TokioInstant>, cx: &mut TaskContext<'_>) -> bool {
        let Login::Holds(ends) = login(&mut self.context) else {
            return true;
        };
        [frame, ends]
            .into_iter()
            .flatten()
            .min()
            .is_some_and(|until| self.poll_deadline(until, cx))
    }

    fn poll_deadline(&mut self, deadline: TokioInstant, cx: &mut TaskContext<'_>) -> bool {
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
            .close_waker
            .as_ref()
            .is_some_and(|w| w.will_wake(cx.waker()))
        {
            return false;
        }
        self.close_waker = Some(cx.waker().clone());
        self.context.watching.keep(cx.waker());
        self.budget.watch_close(cx.waker())
    }

    /// Turns the client away: `text` is the one frame it gets, as Elixir
    /// sends it, before its connection ends.
    fn refuse(&mut self, text: &str) {
        if let Some(frame) = super::super::refusal(text) {
            self.out.push(frame);
        }
        self.enter_eof();
        // It was never let in.
        self.stage = ReadStage::Eof {
            unread: READ_MEANWHILE,
        };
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
                    return Some(Step::Auth(SignIn::asked(credentials, reply)));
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
                Some(Poll::Ready(Step::Auth(SignIn::asked(credentials, reply))))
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
            if matches!(self.stage, ReadStage::Goodbye { .. }) {
                return self.poll_goodbye(cx);
            }
            let drain_eof = matches!(self.stage, ReadStage::Eof { .. });
            match self.out.poll_drive(
                &mut self.stream,
                &self.budget,
                &mut self.orders,
                drain_eof,
                cx,
            ) {
                Poll::Ready(OutResult::Broken) => {
                    self.budget.close();
                    return Poll::Ready(Step::Exit);
                }
                Poll::Ready(OutResult::Finished) => return self.begin_goodbye(cx),
                Poll::Pending => {}
            }
            if drain_eof {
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
            .poll_drive(&mut self.stream, &self.budget, &mut self.orders, false, cx)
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

/// Runs any [`DuplexStream`] connection in one duplex task without
/// splitting. The connection is made here, by the caller, boxed, and the
/// future is the pointer to it (ADR-039): an `async fn` would keep each
/// argument twice, and room for the waits of a sign-in.
pub(super) fn run_stream<S: DuplexStream>(
    stream: S,
    context: Context,
    auth_watch: Option<watch::Receiver<u64>>,
) -> impl Future<Output = ()> + Send + 'static {
    let auth_required = context.session.auth_pending();
    let protected = context.info.clients.protected_mode;
    let refused = super::super::auth::protected_refuses(protected, context.peer, auth_required);
    if refused {
        tracing::debug!("client {} refused: protected mode", context.peer);
    }
    let mut conn = Box::new(DuplexConn::new(stream, context, auth_watch));
    if refused {
        conn.refuse(super::super::auth::PROTECTED);
    }
    Drive::new(conn)
}

/// Runs a plain TCP connection in one duplex task without `into_split`.
pub(in super::super) fn run_plain(
    stream: TcpStream,
    context: Context,
    auth_watch: Option<watch::Receiver<u64>>,
) -> impl Future<Output = ()> + Send + 'static {
    run_stream(stream, context, auth_watch)
}

/// Runs a TLS connection in one duplex task without `tokio::io::split`.
pub(in super::super) fn run_tls<S>(
    stream: TlsStream<S>,
    context: Context,
    auth_watch: Option<watch::Receiver<u64>>,
) -> impl Future<Output = ()> + Send + 'static
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    run_stream(stream, context, auth_watch)
}
