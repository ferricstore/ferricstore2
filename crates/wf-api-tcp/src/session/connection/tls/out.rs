//! Outgoing reply lane ordering, coalescing/vectored writes, and `poll_flush`
//! state for the single-task duplex connection driver (plain TCP and TLS).

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::time::{Instant as TokioInstant, Sleep};

use super::super::super::budget::{ConnBudget, Held};
use super::super::super::stop::{self, Stop};
use super::super::reader::Spare;
use super::super::writer::{
    Lanes, advance_cursor, poll_vectored_once, push_ordered, release_written,
    shrink_idle_writer_vecs,
};
use super::super::{Orders, Outgoing, ReplyFrame, outbox};
use super::DuplexStream;

/// The batch a writer is not said to have grown: replies or permits past
/// it came with a burst.
const KEPT_BATCH: usize = 32;
/// The coalescing buffer a writer is not said to have grown.
const KEPT_COALESCE_BYTES: usize = 4096;

pub(super) enum OutResult {
    Finished,
    Broken,
}

enum Drain {
    Ready,
    Idle,
    Closed,
}

pub(super) struct TlsOut {
    replies: outbox::Receiver,
    lanes: Lanes,
    frames: Vec<ReplyFrame>,
    coalesce: Vec<u8>,
    written: Vec<Held>,
    frame_idx: usize,
    write_off: usize,
    in_coalesce: bool,
    needs_flush: bool,
    send_timeout: Duration,
    send_sleep: Option<Pin<Box<Sleep>>>,
    send_armed: bool,
    /// The server's stop, until this connection told its client of it.
    told: Stop,
}

impl TlsOut {
    pub(super) fn new(replies: outbox::Receiver, send_timeout: Duration, stop: Stop) -> Self {
        Self {
            replies,
            lanes: Lanes::default(),
            frames: Vec::new(),
            coalesce: Vec::new(),
            written: Vec::new(),
            frame_idx: 0,
            write_off: 0,
            in_coalesce: false,
            needs_flush: false,
            send_timeout,
            send_sleep: None,
            send_armed: false,
            told: stop,
        }
    }

    /// Queues `frame` to be written as it is, ahead of any reply.
    pub(super) fn push(&mut self, frame: Vec<u8>) {
        self.frames.push(ReplyFrame::from_vec(frame));
    }

    pub(super) fn has_pending(&self) -> bool {
        self.needs_flush || !self.frames.is_empty() || self.in_coalesce
    }

    /// Whether the writer, with nothing to write, holds memory it would
    /// give back once the connection is idle.
    pub(super) fn has_idle_cap(&self) -> bool {
        !self.has_pending()
            && (self.coalesce.capacity() > 0
                || self.frames.capacity() > 0
                || self.written.capacity() > 0
                || self.replies.has_capacity())
    }

    /// The bytes the writer's queues and batch buffers hold.
    #[cfg(test)]
    pub(super) fn held_bytes(&self) -> usize {
        self.replies
            .held_bytes()
            .saturating_add(
                self.frames
                    .capacity()
                    .saturating_mul(size_of::<ReplyFrame>()),
            )
            .saturating_add(self.written.capacity().saturating_mul(size_of::<Held>()))
            .saturating_add(self.coalesce.capacity())
    }

    /// What the writer, with nothing to write, would give back: nothing,
    /// what a reply or two left, or what a burst grew. A connection sets
    /// its shrink timer for the last alone, as it did when the writer kept
    /// the rest (ADR-039).
    pub(super) fn spare(&self) -> Spare {
        if !self.has_idle_cap() {
            Spare::None
        } else if self.coalesce.capacity() > KEPT_COALESCE_BYTES
            || self.frames.capacity() > KEPT_BATCH
            || self.written.capacity() > KEPT_BATCH
        {
            Spare::Grown
        } else {
            Spare::Small
        }
    }

    pub(super) fn shrink_idle(&mut self) {
        if !self.has_pending() {
            shrink_idle_writer_vecs(&mut self.frames, &mut self.coalesce, &mut self.written);
            if self.replies.has_capacity() {
                self.replies.shrink_idle();
            }
        }
    }

    fn pending_slice(&self) -> &[u8] {
        if self.in_coalesce {
            self.coalesce.get(self.write_off..).unwrap_or_default()
        } else {
            self.frames
                .first()
                .and_then(|frame| frame.get(self.write_off..))
                .unwrap_or_default()
        }
    }

    fn prepare_batch(&mut self, vectored: bool) {
        self.frame_idx = 0;
        self.write_off = 0;
        if self.frames.len() <= 1 || vectored {
            self.in_coalesce = false;
            return;
        }
        self.coalesce.clear();
        self.coalesce
            .reserve(self.frames.iter().map(ReplyFrame::len).sum());
        for frame in &self.frames {
            self.coalesce.extend_from_slice(frame.as_slice());
        }
        self.frames.clear();
        self.in_coalesce = true;
    }

    fn drain_available(&mut self, orders: &mut Orders, first: Outgoing) -> bool {
        push_ordered(
            &mut self.lanes,
            orders,
            first,
            &mut self.frames,
            &mut self.written,
        );
        while let Ok(more) = self.replies.try_recv() {
            push_ordered(
                &mut self.lanes,
                orders,
                more,
                &mut self.frames,
                &mut self.written,
            );
        }
        !self.frames.is_empty()
    }

    fn drain_replies(
        &mut self,
        orders: &mut Orders,
        cx: &mut Context<'_>,
        drain_eof: bool,
        vectored: bool,
    ) -> Drain {
        // A client whose connection ends anyway is not told to go.
        if !drain_eof && let Some(grace) = self.told.told() {
            let frame = stop::goaway(grace);
            if !frame.is_empty() {
                self.frames.push(ReplyFrame::from_vec(frame));
            }
        }
        while self.frames.is_empty() {
            match self.replies.poll_recv(cx) {
                Poll::Ready(Some(first)) => {
                    let _ready = self.drain_available(orders, first);
                }
                Poll::Ready(None) if drain_eof => return Drain::Closed,
                Poll::Ready(None) | Poll::Pending => return Drain::Idle,
            }
        }
        self.prepare_batch(vectored);
        Drain::Ready
    }

    fn poll_send_deadline(&mut self, cx: &mut Context<'_>) -> Poll<OutResult> {
        if !self.send_armed {
            let target = TokioInstant::now()
                .checked_add(self.send_timeout)
                .unwrap_or_else(TokioInstant::now);
            if let Some(sleep) = self.send_sleep.as_mut() {
                sleep.as_mut().reset(target);
            } else {
                self.send_sleep = Some(Box::pin(tokio::time::sleep_until(target)));
            }
            self.send_armed = true;
        }
        if let Some(sleep) = self.send_sleep.as_mut()
            && sleep.as_mut().poll(cx).is_ready()
        {
            self.send_armed = false;
            return Poll::Ready(OutResult::Broken);
        }
        Poll::Pending
    }

    /// With nothing left to write, what `written` still holds is the
    /// permits of requests that want no reply, which no flush would release.
    fn release_quiet(&mut self, budget: &ConnBudget) {
        if !self.written.is_empty() {
            release_written(budget, &mut self.written);
        }
    }

    fn finish_flushed(&mut self, budget: &ConnBudget) {
        self.needs_flush = false;
        self.in_coalesce = false;
        self.frames.clear();
        self.coalesce.clear();
        self.frame_idx = 0;
        self.write_off = 0;
        self.send_armed = false;
        release_written(budget, &mut self.written);
    }

    fn poll_write_vectored_pending<S: DuplexStream>(
        &mut self,
        stream: &mut S,
        cx: &mut Context<'_>,
    ) -> Poll<OutResult> {
        while self.frame_idx < self.frames.len() {
            match poll_vectored_once(stream, cx, &self.frames, self.frame_idx, self.write_off) {
                Poll::Ready((0, _)) => break,
                Poll::Ready((_, Ok(0) | Err(_))) => return Poll::Ready(OutResult::Broken),
                Poll::Ready((_, Ok(wrote))) => {
                    advance_cursor(
                        &self.frames,
                        &mut self.frame_idx,
                        &mut self.write_off,
                        wrote,
                    );
                    self.needs_flush = true;
                }
                Poll::Pending => return self.poll_send_deadline(cx),
            }
        }
        Poll::Ready(OutResult::Finished)
    }

    fn poll_write_pending<S: DuplexStream>(
        &mut self,
        stream: &mut S,
        cx: &mut Context<'_>,
    ) -> Poll<OutResult> {
        if !self.in_coalesce && self.frames.len() > 1 {
            return self.poll_write_vectored_pending(stream, cx);
        }
        while !self.pending_slice().is_empty() {
            let slice = self.pending_slice();
            match Pin::new(&mut *stream).poll_write(cx, slice) {
                Poll::Ready(Ok(0) | Err(_)) => return Poll::Ready(OutResult::Broken),
                Poll::Ready(Ok(n)) => {
                    self.write_off = self.write_off.saturating_add(n);
                    self.needs_flush = true;
                }
                Poll::Pending => return self.poll_send_deadline(cx),
            }
        }
        Poll::Ready(OutResult::Finished)
    }

    fn ensure_pending<S: DuplexStream>(
        &mut self,
        stream: &S,
        orders: &mut Orders,
        drain_eof: bool,
        cx: &mut Context<'_>,
    ) -> Option<Poll<OutResult>> {
        if self.has_pending() {
            return None;
        }
        let vectored = stream.prefers_vectored();
        match self.drain_replies(orders, cx, drain_eof, vectored) {
            Drain::Ready => None,
            Drain::Closed => Some(Poll::Ready(OutResult::Finished)),
            Drain::Idle if stream.wants_write() => {
                self.needs_flush = true;
                None
            }
            Drain::Idle => Some(Poll::Pending),
        }
    }

    pub(super) fn poll_drive<S: DuplexStream>(
        &mut self,
        stream: &mut S,
        budget: &ConnBudget,
        orders: &mut Orders,
        drain_eof: bool,
        cx: &mut Context<'_>,
    ) -> Poll<OutResult> {
        loop {
            if let Some(done) = self.ensure_pending(stream, orders, drain_eof, cx) {
                self.release_quiet(budget);
                return done;
            }
            match self.poll_write_pending(stream, cx) {
                Poll::Ready(OutResult::Finished) => {}
                other => return other,
            }
            if !self.needs_flush && !stream.wants_write() {
                continue;
            }
            match Pin::new(&mut *stream).poll_flush(cx) {
                Poll::Ready(Ok(())) => self.finish_flushed(budget),
                Poll::Ready(Err(_)) => return Poll::Ready(OutResult::Broken),
                Poll::Pending => return self.poll_send_deadline(cx),
            }
        }
    }
}
