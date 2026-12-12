//! Single-task duplex TLS connection driver: owns [`TlsStream`] directly
//! without `tokio::io::split`'s `std::sync::Mutex` or a second writer task,
//! coalesces multi-frame replies to avoid `rustls::write_vectored` allocations,
//! and explicitly drives `poll_flush` so buffered ciphertext never stalls under
//! kernel write backpressure.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::sync::watch;
use tokio::time::{Instant as TokioInstant, Sleep};
use tokio_rustls::server::TlsStream;
use wf_application::commands::queue::{BatchOp, ServiceError};

use crate::frame::Header;

use super::super::budget::{ConnBudget, Permits};
use super::super::dispatch::{self, Context, Negotiated};
use super::super::generic;
use super::coalesce::{dispatch_coalesced_burst, dispatch_coalesced_gets};
use super::reader::{BodyRef, FrameBuf};
use super::{FrameAction, Orders, Outgoing, ReplyTo, dispatch_frame, wait_closed};

mod out;
mod read;
#[cfg(test)]
mod tests;

use out::{OutResult, TlsOut};
use read::{ReadOutcome, ReadStage};

type ClosedFut = Pin<Box<dyn Future<Output = ()> + Send>>;

enum Step {
    Exit,
    Auth(Result<(Vec<u8>, Vec<u8>), ServiceError>, ReplyTo),
}

struct TlsConn<S> {
    stream: TlsStream<S>,
    context: Context,
    budget: Arc<ConnBudget>,
    outgoing: Option<UnboundedSender<Outgoing>>,
    closed: ClosedFut,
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

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> TlsConn<S> {
    fn new(
        stream: TlsStream<S>,
        context: Context,
        auth_watch: Option<watch::Receiver<u64>>,
    ) -> Self {
        let (outgoing, replies) = unbounded_channel();
        let budget = ConnBudget::new(
            context.info.in_flight,
            context.info.connections,
            Arc::clone(&context.node),
        );
        let closed: ClosedFut = Box::pin(wait_closed(budget.closing()));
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
        if dispatch::is_batchable_write(&header) && self.frames.peek_complete_buffered().is_some() {
            dispatch_coalesced_burst(
                &mut self.context,
                self.negotiated,
                &mut self.frames,
                (&self.budget, outgoing, &mut self.orders),
                (header, body_ref, reply),
                &mut self.batch_ops,
            );
            return ReadOutcome::Progress;
        }
        if generic::is_coalesceable_get(&header) && self.frames.peek_complete_buffered().is_some() {
            dispatch_coalesced_gets(
                &mut self.context,
                &mut self.negotiated,
                &mut self.frames,
                (&self.budget, outgoing, &mut self.orders),
                (header, body_ref, reply),
            );
            return ReadOutcome::Progress;
        }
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

    fn poll_step(&mut self, cx: &mut TaskContext<'_>) -> Poll<Step> {
        loop {
            if self.budget.is_closing() || self.closed.as_mut().poll(cx).is_ready() {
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
            let had_wants_write = self.stream.get_ref().1.wants_write();
            match self.poll_read_stage(cx) {
                ReadOutcome::Progress => {}
                ReadOutcome::Exit => return Poll::Ready(Step::Exit),
                ReadOutcome::Auth(credentials, reply) => {
                    return Poll::Ready(Step::Auth(credentials, reply));
                }
                ReadOutcome::Pending
                    if !had_wants_write && self.stream.get_ref().1.wants_write() => {}
                ReadOutcome::Pending => return Poll::Pending,
            }
        }
    }

    fn poll_flush_pending(&mut self, cx: &mut TaskContext<'_>) -> Poll<bool> {
        if self.budget.is_closing() || self.closed.as_mut().poll(cx).is_ready() {
            return Poll::Ready(false);
        }
        if !self.out.has_pending() && !self.stream.get_ref().1.wants_write() {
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
            Poll::Pending if !self.out.has_pending() && !self.stream.get_ref().1.wants_write() => {
                Poll::Ready(true)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Runs a TLS connection in one duplex task without `tokio::io::split`.
pub(in super::super) async fn run_tls<S>(
    mut stream: TlsStream<S>,
    context: Context,
    auth_watch: Option<watch::Receiver<u64>>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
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
    let mut conn = TlsConn::new(stream, context, auth_watch);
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
