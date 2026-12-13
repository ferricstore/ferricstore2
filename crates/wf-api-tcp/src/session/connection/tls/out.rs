//! Outgoing reply lane ordering, coalescing/vectored writes, and `poll_flush`
//! state for the single-task duplex connection driver (plain TCP and TLS).

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::{Instant as TokioInstant, Sleep};

use super::super::super::budget::{ConnBudget, Held};
use super::super::super::stop::{self, Stop, ToldWait};
use super::super::writer::{
    Lanes, advance_cursor, poll_vectored_once, push_ordered, release_written,
    shrink_idle_writer_vecs,
};
use super::super::{Outgoing, ReplyFrame};
use super::DuplexStream;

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
    replies: UnboundedReceiver<Outgoing>,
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
    told: Option<Box<ToldWait>>,
}

impl TlsOut {
    pub(super) fn new(
        replies: UnboundedReceiver<Outgoing>,
        send_timeout: Duration,
        stop: Stop,
    ) -> Self {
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
            told: stop.told_wait(),
        }
    }

    pub(super) fn has_pending(&self) -> bool {
        self.needs_flush || !self.frames.is_empty() || self.in_coalesce
    }

    pub(super) fn has_idle_cap(&self) -> bool {
        !self.has_pending()
            && (self.coalesce.capacity() > 4096
                || self.frames.capacity() > 32
                || self.written.capacity() > 32)
    }

    pub(super) fn shrink_idle(&mut self) {
        if !self.has_pending() {
            shrink_idle_writer_vecs(&mut self.frames, &mut self.coalesce, &mut self.written);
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

    fn drain_available(&mut self, first: Outgoing) -> bool {
        push_ordered(&mut self.lanes, first, &mut self.frames, &mut self.written);
        while let Ok(more) = self.replies.try_recv() {
            push_ordered(&mut self.lanes, more, &mut self.frames, &mut self.written);
        }
        !self.frames.is_empty()
    }

    fn drain_replies(&mut self, cx: &mut Context<'_>, drain_eof: bool, vectored: bool) -> Drain {
        if let Some(told) = self.told.as_mut()
            && let Poll::Ready(grace) = told.poll(cx)
        {
            self.told = None;
            let frame = stop::goaway(grace);
            if !frame.is_empty() {
                self.frames.push(ReplyFrame::from_vec(frame));
            }
        }
        while self.frames.is_empty() {
            match self.replies.poll_recv(cx) {
                Poll::Ready(Some(first)) => {
                    let _ready = self.drain_available(first);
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
        drain_eof: bool,
        cx: &mut Context<'_>,
    ) -> Option<Poll<OutResult>> {
        if self.has_pending() {
            return None;
        }
        let vectored = stream.prefers_vectored();
        match self.drain_replies(cx, drain_eof, vectored) {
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
        drain_eof: bool,
        cx: &mut Context<'_>,
    ) -> Poll<OutResult> {
        loop {
            if let Some(done) = self.ensure_pending(stream, drain_eof, cx) {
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
