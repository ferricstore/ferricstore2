//! Reusable connection read buffer, large-frame scratch storage, and idle
//! timer state for the single-task duplex connection driver.

use std::mem::MaybeUninit;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::watch;
use tokio::time::Instant as TokioInstant;

use crate::frame::{HEADER_LEN, Header};

use super::super::BODY_CHUNK;
use super::idle;
use super::waits::{self, Login, Waits};

/// The read buffer a connection gets with the first bytes of a request
/// (512 B). While it waits for one it holds none (ADR-039).
pub(super) const IDLE_READ_BUF_BYTES: usize = 512;
/// First active growth target once a read fills the idle buffer (4 KiB).
pub(super) const ACTIVE_READ_BUF_BYTES: usize = 4 * 1024;
/// Maximum user-space read buffer size for buffered frames (64 KiB).
pub(in super::super) const MAX_READ_BUF_BYTES: usize = 64 * 1024;
const IDLE_TAIL_FILL_GROW: usize = IDLE_READ_BUF_BYTES / 2;
const ACTIVE_TAIL_FILL_GROW: usize = ACTIVE_READ_BUF_BYTES / 2;
const MAX_KEPT_SCRATCH_BYTES: usize = 256 * 1024;

/// Where a read frame's body bytes live until the next read.
#[derive(Clone, Copy)]
pub(in super::super) enum BodyRef {
    Buffered { start: usize, end: usize },
    Scratch { len: usize },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in super::super) enum FillNow {
    Done,
    Eof,
    Pending,
}

/// Reads a request's first bytes for a connection that holds no read
/// buffer, and gives it one with the bytes in it. The bytes are read onto
/// the stack, so a connection that only waits costs no buffer.
pub(super) fn poll_first_read<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    cx: &mut Context<'_>,
) -> Poll<usize> {
    let mut first = [MaybeUninit::<u8>::uninit(); IDLE_READ_BUF_BYTES];
    let mut read_buf = ReadBuf::uninit(&mut first);
    let Poll::Ready(read) = Pin::new(reader).poll_read(cx, &mut read_buf) else {
        return Poll::Pending;
    };
    let filled = read_buf.filled();
    if read.is_err() || filled.is_empty() {
        return Poll::Ready(0);
    }
    let mut fresh = vec![0_u8; IDLE_READ_BUF_BYTES];
    if let Some(start) = fresh.get_mut(..filled.len()) {
        start.copy_from_slice(filled);
    }
    *buf = fresh;
    Poll::Ready(filled.len())
}

/// Reusable read buffer + idle timer state.
pub(in super::super) struct FrameBuf {
    pub(super) buf: Vec<u8>,
    pos: u32,
    end: u32,
    scratch_filled: usize,
    pub(super) scratch: Vec<u8>,
    pub(super) idle: Box<idle::IdleState>,
}

impl FrameBuf {
    pub(in super::super) fn new(auth_watch: Option<watch::Receiver<u64>>) -> Self {
        Self {
            buf: Vec::new(),
            pos: 0,
            end: 0,
            scratch_filled: 0,
            scratch: Vec::new(),
            idle: Box::new(idle::IdleState::new(auth_watch)),
        }
    }

    fn pos(&self) -> usize {
        usize::try_from(self.pos).unwrap_or(0)
    }

    fn end(&self) -> usize {
        usize::try_from(self.end).unwrap_or(0)
    }

    fn set_pos(&mut self, value: usize) {
        self.pos = u32::try_from(value).unwrap_or(u32::MAX);
    }

    fn set_end(&mut self, value: usize) {
        self.end = u32::try_from(value).unwrap_or(u32::MAX);
    }

    pub(in super::super) fn available(&self) -> usize {
        self.end().saturating_sub(self.pos())
    }

    /// Gives back both buffers with what is in them: no request is read now.
    pub(in super::super) fn release_all(&mut self) {
        (self.buf, self.scratch) = (Vec::new(), Vec::new());
        (self.pos, self.end, self.scratch_filled) = (0, 0, 0);
    }

    /// The bytes the reader's buffers hold.
    #[cfg(test)]
    pub(in super::super) fn held_bytes(&self) -> usize {
        self.buf.capacity().saturating_add(self.scratch.capacity())
    }

    pub(in super::super) fn last_activity(&self) -> TokioInstant {
        self.idle.last_activity()
    }

    pub(in super::super) fn idle_waits(idle: Duration) -> (Duration, Duration) {
        waits::idle_waits(idle)
    }

    pub(in super::super) fn peek_complete_buffered(&self) -> Option<Result<(Header, usize), ()>> {
        self.peek_complete_at(self.pos())
    }

    /// Peeks the complete frame immediately following an unreleased `body`
    /// slice so coalesced dispatch only activates when a compatible follower is
    /// already sitting in the read buffer.
    pub(in super::super) fn peek_complete_after(
        &self,
        body: &BodyRef,
    ) -> Option<Result<(Header, usize), ()>> {
        let offset = match *body {
            BodyRef::Buffered { end, .. } => end,
            BodyRef::Scratch { .. } => self.pos(),
        };
        self.peek_complete_at(offset)
    }

    fn peek_complete_at(&self, offset: usize) -> Option<Result<(Header, usize), ()>> {
        let avail = self.end().saturating_sub(offset);
        if avail < HEADER_LEN {
            return None;
        }
        let header_end = offset.saturating_add(HEADER_LEN);
        let bytes: [u8; HEADER_LEN] = self.buf.get(offset..header_end)?.try_into().ok()?;
        let Ok(header) = Header::parse_request(bytes) else {
            return Some(Err(()));
        };
        let Ok(length) = usize::try_from(header.body_len) else {
            return Some(Err(()));
        };
        if avail.saturating_sub(HEADER_LEN) < length {
            return None;
        }
        Some(Ok((header, length)))
    }

    pub(in super::super) fn take_complete_buffered(&mut self, length: usize) -> BodyRef {
        let start = self.pos().saturating_add(HEADER_LEN);
        let end = start.saturating_add(length);
        self.set_pos(start);
        BodyRef::Buffered { start, end }
    }

    pub(in super::super) fn take_header_buffered(&mut self) -> Option<Header> {
        let pos = self.pos();
        let header_end = pos.saturating_add(HEADER_LEN);
        let bytes: [u8; HEADER_LEN] = self.buf.get(pos..header_end)?.try_into().ok()?;
        self.set_pos(header_end);
        if self.pos == self.end {
            self.pos = 0;
            self.end = 0;
        }
        Header::parse_request(bytes).ok()
    }

    pub(in super::super) fn body_slice(&self, body: &BodyRef) -> &[u8] {
        match *body {
            BodyRef::Buffered { start, end } => self.buf.get(start..end).unwrap_or_default(),
            BodyRef::Scratch { len } => self.scratch.get(..len).unwrap_or_default(),
        }
    }

    pub(in super::super) fn release_body(&mut self, body: BodyRef) {
        match body {
            BodyRef::Buffered { end, .. } => {
                self.set_pos(end);
                if self.pos == self.end {
                    self.pos = 0;
                    self.end = 0;
                }
            }
            BodyRef::Scratch { .. } => {
                self.scratch.clear();
                self.scratch_filled = 0;
                if self.scratch.capacity() > MAX_KEPT_SCRATCH_BYTES {
                    self.scratch.shrink_to(0);
                }
            }
        }
    }

    pub(in super::super) fn take_buffered_body(&self, length: usize) -> BodyRef {
        let start = self.pos();
        BodyRef::Buffered {
            start,
            end: start.saturating_add(length),
        }
    }

    pub(in super::super) fn record_read(&mut self, got: usize) {
        if got > 0 {
            self.set_end(self.end().saturating_add(got));
            self.maybe_grow_after_fill(got);
            self.idle.note_activity();
        }
    }

    pub(in super::super) fn prepare_buffered(&mut self, needed: usize) {
        if needed > self.buf.len() {
            self.grow_buf_to(needed);
        }
        if self.buf.len().saturating_sub(self.pos()) < needed {
            self.compact();
        }
    }

    pub(in super::super) fn prime_scratch(&mut self, length: usize) {
        self.scratch.clear();
        self.scratch_filled = 0;
        let avail = self.available();
        let take_buf = avail.min(length);
        if take_buf > 0 {
            let pos = self.pos();
            let slice_end = pos.saturating_add(take_buf);
            if let Some(buffered) = self.buf.get(pos..slice_end) {
                self.scratch.reserve(length.min(BODY_CHUNK).max(take_buf));
                self.scratch.extend_from_slice(buffered);
                self.scratch_filled = buffered.len();
            }
            self.set_pos(slice_end);
            if self.pos == self.end {
                self.pos = 0;
                self.end = 0;
            }
        }
    }

    pub(in super::super) fn poll_idle_read<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
        waits: &mut Waits<'_>,
        (last_session_check, look, on_idle): (
            &mut TokioInstant,
            &mut impl FnMut() -> Login,
            &mut impl FnMut(),
        ),
        cx: &mut Context<'_>,
    ) -> Poll<Option<usize>> {
        self.pos = 0;
        self.end = 0;
        idle::poll_first_byte(
            reader,
            (&mut self.buf, &mut self.scratch),
            &mut self.idle,
            waits,
            (last_session_check, look, on_idle),
            cx,
        )
    }

    pub(in super::super) fn poll_fill_now<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
        cx: &mut Context<'_>,
        needed: usize,
    ) -> FillNow {
        while self.available() < needed {
            let end = self.end();
            let Some(tail) = self.buf.get_mut(end..) else {
                return FillNow::Eof;
            };
            let mut read_buf = ReadBuf::new(tail);
            let polled = Pin::new(&mut *reader).poll_read(cx, &mut read_buf);
            let got = read_buf.filled().len();
            match polled {
                Poll::Ready(Ok(())) if got == 0 => return FillNow::Eof,
                Poll::Ready(Ok(())) => self.record_read(got),
                Poll::Ready(Err(_)) => return FillNow::Eof,
                Poll::Pending => return FillNow::Pending,
            }
        }
        FillNow::Done
    }

    fn poll_scratch_step<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
        cx: &mut Context<'_>,
        length: usize,
    ) -> FillNow {
        if self.scratch.len() == self.scratch_filled {
            let rem = length.saturating_sub(self.scratch_filled);
            let target = self.scratch_filled.saturating_add(rem.min(BODY_CHUNK));
            self.scratch.resize(target, 0);
        }
        let read_end = self.scratch.len().min(length);
        let Some(dst) = self.scratch.get_mut(self.scratch_filled..read_end) else {
            return FillNow::Eof;
        };
        let mut read_buf = ReadBuf::new(dst);
        let polled = Pin::new(reader).poll_read(cx, &mut read_buf);
        let got = read_buf.filled().len();
        match polled {
            Poll::Ready(Ok(())) if got == 0 => {
                self.scratch.truncate(self.scratch_filled);
                FillNow::Eof
            }
            Poll::Ready(Ok(())) => {
                self.scratch_filled = self.scratch_filled.saturating_add(got);
                self.idle.note_activity();
                FillNow::Done
            }
            Poll::Ready(Err(_)) => {
                self.scratch.truncate(self.scratch_filled);
                FillNow::Eof
            }
            Poll::Pending => FillNow::Pending,
        }
    }

    pub(in super::super) fn poll_fill_scratch<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
        cx: &mut Context<'_>,
        length: usize,
    ) -> FillNow {
        while self.scratch_filled < length {
            match self.poll_scratch_step(reader, cx, length) {
                FillNow::Done => {}
                other => return other,
            }
        }
        self.scratch.truncate(length);
        FillNow::Done
    }

    fn grow_buf_to(&mut self, min_len: usize) {
        let target = min_len
            .checked_next_power_of_two()
            .unwrap_or(MAX_READ_BUF_BYTES)
            .clamp(ACTIVE_READ_BUF_BYTES, MAX_READ_BUF_BYTES);
        if target > self.buf.len() {
            self.buf.resize(target, 0);
        }
    }

    fn maybe_grow_after_fill(&mut self, got: usize) {
        let min_fill = if self.buf.len() < ACTIVE_READ_BUF_BYTES {
            IDLE_TAIL_FILL_GROW
        } else {
            ACTIVE_TAIL_FILL_GROW
        };
        if self.end() == self.buf.len()
            && (self.pos == 0 || got >= min_fill)
            && self.buf.len() < MAX_READ_BUF_BYTES
        {
            let next = self
                .buf
                .len()
                .saturating_mul(2)
                .clamp(ACTIVE_READ_BUF_BYTES, MAX_READ_BUF_BYTES);
            self.buf.resize(next, 0);
        }
    }

    pub(super) fn compact(&mut self) {
        if self.pos == 0 {
            return;
        }
        let avail = self.available();
        if avail > 0 {
            let pos = self.pos();
            let end = self.end();
            self.buf.copy_within(pos..end, 0);
        }
        self.pos = 0;
        self.set_end(avail);
    }
}
