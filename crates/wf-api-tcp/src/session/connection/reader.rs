//! Buffered FSNP frame reader: amortizes TCP `read()` syscalls, Tokio timers,
//! and body allocations across pipelined frames while preserving exact idle,
//! frame-assembly, and session-check timeouts.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};
use tokio::sync::watch;
use tokio::time::timeout;

use crate::frame::{HEADER_LEN, Header};

use super::super::budget::ConnBudget;
use super::{BODY_CHUNK, unless_closing_pinned};

mod idle;
#[cfg(test)]
mod tests;

/// Idle/initial user-space read buffer size (512 B): fits a 24-byte header
/// plus compact `PUSH.CREDIT` / `CLAIM_DUE` / `PING` frames in one syscall
/// with zero reallocation while keeping thousands of idle workers compact.
const IDLE_READ_BUF_BYTES: usize = 512;
/// First active growth target once a read fills the idle buffer or a body
/// exceeds it (4 KiB), avoiding small intermediate reallocations.
const ACTIVE_READ_BUF_BYTES: usize = 4 * 1024;
/// Maximum user-space read buffer size; holds multiple typical FSNP frames per
/// read once a connection shows pipelined or medium-frame traffic (64 KiB).
const MAX_READ_BUF_BYTES: usize = 64 * 1024;
/// Minimum tail fill (when `pos > 0`) that triggers growth from the idle buffer.
const IDLE_TAIL_FILL_GROW: usize = IDLE_READ_BUF_BYTES / 2;
/// Minimum tail fill (when `pos > 0`) that triggers growth from active buffers.
const ACTIVE_TAIL_FILL_GROW: usize = ACTIVE_READ_BUF_BYTES / 2;
/// Scratch buffer capacity above which it is shrunk immediately after a large frame.
const MAX_KEPT_SCRATCH_BYTES: usize = 256 * 1024;

/// A reusable buffered reader over one connection's [`AsyncRead`] half.
pub(super) struct FrameReader<R> {
    reader: R,
    buf: Vec<u8>,
    pos: usize,
    end: usize,
    scratch: Vec<u8>,
}

/// Where a read frame's body bytes live until the next read.
#[derive(Clone, Copy)]
pub(super) enum BodyRef {
    Buffered { start: usize, end: usize },
    Scratch { len: usize },
}

enum FillNow {
    Done,
    Eof,
    Pending,
}

impl<R: AsyncRead + Unpin> FrameReader<R> {
    pub(super) fn new(reader: R) -> Self {
        Self {
            reader,
            buf: vec![0_u8; IDLE_READ_BUF_BYTES],
            pos: 0,
            end: 0,
            scratch: Vec::new(),
        }
    }

    pub(super) fn available(&self) -> usize {
        self.end.saturating_sub(self.pos)
    }

    /// Peeks the next frame if its full header and body are already present in
    /// the user-space read buffer without consuming any bytes. Returns `None`
    /// when more bytes must be read from the socket, `Some(Err(()))` on an
    /// invalid header, or `Some(Ok((header, body_len)))` when ready.
    pub(super) fn peek_complete_buffered(&self) -> Option<Result<(Header, usize), ()>> {
        if self.available() < HEADER_LEN {
            return None;
        }
        let header_end = self.pos.saturating_add(HEADER_LEN);
        let bytes: [u8; HEADER_LEN] = self.buf.get(self.pos..header_end)?.try_into().ok()?;
        let Ok(header) = Header::parse_request(bytes) else {
            return Some(Err(()));
        };
        let Ok(length) = usize::try_from(header.body_len) else {
            return Some(Err(()));
        };
        if self.available().saturating_sub(HEADER_LEN) < length {
            return None;
        }
        Some(Ok((header, length)))
    }

    /// Consumes a complete buffered frame previously validated by
    /// [`Self::peek_complete_buffered`].
    pub(super) fn take_complete_buffered(&mut self, length: usize) -> BodyRef {
        let start = self.pos.saturating_add(HEADER_LEN);
        let end = start.saturating_add(length);
        self.pos = start;
        BodyRef::Buffered { start, end }
    }

    pub(super) fn body_slice(&self, body: &BodyRef) -> &[u8] {
        match *body {
            BodyRef::Buffered { start, end } => self.buf.get(start..end).unwrap_or_default(),
            BodyRef::Scratch { len } => self.scratch.get(..len).unwrap_or_default(),
        }
    }

    pub(super) fn release_body(&mut self, body: BodyRef) {
        match body {
            BodyRef::Buffered { end, .. } => {
                self.pos = end;
                if self.pos == self.end {
                    self.pos = 0;
                    self.end = 0;
                }
            }
            BodyRef::Scratch { .. } => {
                self.scratch.clear();
                if self.scratch.capacity() > MAX_KEPT_SCRATCH_BYTES {
                    self.scratch.shrink_to(0);
                }
            }
        }
    }

    fn record_read(&mut self, got: usize) {
        if got > 0 {
            self.end = self.end.saturating_add(got);
            self.maybe_grow_after_fill(got);
        }
    }

    /// Attempts one non-blocking read into an empty buffer without boxing or
    /// arming timers, returning `None` when the socket would block.
    pub(super) fn try_read_first_now(&mut self) -> impl Future<Output = Option<usize>> + '_ {
        self.pos = 0;
        self.end = 0;
        std::future::poll_fn(|cx| {
            let mut read_buf = ReadBuf::new(&mut self.buf);
            match Pin::new(&mut self.reader).poll_read(cx, &mut read_buf) {
                Poll::Ready(Ok(())) => {
                    let got = read_buf.filled().len();
                    self.record_read(got);
                    Poll::Ready(Some(got))
                }
                Poll::Ready(Err(_)) => Poll::Ready(Some(0)),
                Poll::Pending => Poll::Ready(None),
            }
        })
    }

    /// Reads the next 24-byte FSNP header, waiting up to `idle` while empty
    /// and nothing is in flight, and up to `frame_timeout` once the first byte
    /// has arrived.
    pub(super) async fn read_header(
        &mut self,
        (idle, frame_timeout): (Duration, Duration),
        budget: &ConnBudget,
        holds: &mut impl FnMut() -> bool,
        closed: &mut Pin<Box<impl Future<Output = ()>>>,
        auth_watch: Option<&mut watch::Receiver<u64>>,
    ) -> Option<Header> {
        if self.available() == 0 {
            let mut got = self.try_read_first_now().await;
            if got.is_none() {
                idle::prepare_idle(&mut self.buf, &mut self.scratch, budget);
                let read = unless_closing_pinned(
                    idle::read_first_idle(
                        &mut self.reader,
                        &mut self.buf,
                        (idle, budget),
                        holds,
                        auth_watch,
                    ),
                    closed.as_mut(),
                )
                .await?;
                self.record_read(read);
                got = Some(read);
            }
            if got == Some(0) {
                return None;
            }
        }
        if self.available() < HEADER_LEN && !self.fill_at_least(HEADER_LEN, frame_timeout).await {
            return None;
        }
        let header_end = self.pos.saturating_add(HEADER_LEN);
        let bytes: [u8; HEADER_LEN] = self.buf.get(self.pos..header_end)?.try_into().ok()?;
        self.pos = header_end;
        if self.pos == self.end {
            self.pos = 0;
            self.end = 0;
        }
        Header::parse_request(bytes).ok()
    }

    /// Reads `length` body bytes within `frame_timeout`, borrowing from the
    /// internal buffer when possible or reusing `scratch` for large frames.
    pub(super) async fn read_body(
        &mut self,
        length: usize,
        frame_timeout: Duration,
    ) -> Option<BodyRef> {
        if length == 0 {
            return Some(BodyRef::Buffered {
                start: self.pos,
                end: self.pos,
            });
        }
        if length <= MAX_READ_BUF_BYTES {
            if length > self.buf.len() {
                self.grow_buf_to(length);
            }
            if self.available() < length && !self.fill_at_least(length, frame_timeout).await {
                return None;
            }
            let start = self.pos;
            let end = start.saturating_add(length);
            return Some(BodyRef::Buffered { start, end });
        }
        Box::pin(self.read_large_body(length, frame_timeout)).await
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
        if self.end == self.buf.len()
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

    fn compact(&mut self) {
        if self.pos == 0 {
            return;
        }
        let avail = self.available();
        if avail > 0 {
            self.buf.copy_within(self.pos..self.end, 0);
        }
        self.pos = 0;
        self.end = avail;
    }

    fn poll_fill_now(&mut self, cx: &mut Context<'_>, needed: usize) -> FillNow {
        while self.available() < needed {
            let Some(tail) = self.buf.get_mut(self.end..) else {
                return FillNow::Eof;
            };
            let mut read_buf = ReadBuf::new(tail);
            let polled = Pin::new(&mut self.reader).poll_read(cx, &mut read_buf);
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

    async fn fill_at_least(&mut self, needed: usize, frame_timeout: Duration) -> bool {
        if self.buf.len().saturating_sub(self.pos) < needed {
            self.compact();
        }
        let step = std::future::poll_fn(|cx| Poll::Ready(self.poll_fill_now(cx, needed))).await;
        match step {
            FillNow::Done => true,
            FillNow::Eof => false,
            FillNow::Pending => Box::pin(self.fill_at_least_slow(needed, frame_timeout)).await,
        }
    }

    async fn fill_at_least_slow(&mut self, needed: usize, frame_timeout: Duration) -> bool {
        let deadline = Instant::now().checked_add(frame_timeout);
        while self.available() < needed {
            let left = deadline.map_or(frame_timeout, |at| {
                at.saturating_duration_since(Instant::now())
            });
            if left.is_zero() {
                return false;
            }
            let Some(tail) = self.buf.get_mut(self.end..) else {
                return false;
            };
            match timeout(left, self.reader.read(tail)).await {
                Ok(Ok(0) | Err(_)) | Err(_) => return false,
                Ok(Ok(n)) => self.record_read(n),
            }
        }
        true
    }

    async fn read_large_body(&mut self, length: usize, frame_timeout: Duration) -> Option<BodyRef> {
        self.scratch.clear();
        let avail = self.available();
        let take_buf = avail.min(length);
        if take_buf > 0 {
            let slice_end = self.pos.saturating_add(take_buf);
            let buffered = self.buf.get(self.pos..slice_end)?;
            self.scratch.reserve(length.min(BODY_CHUNK).max(take_buf));
            self.scratch.extend_from_slice(buffered);
            self.pos = slice_end;
            if self.pos == self.end {
                self.pos = 0;
                self.end = 0;
            }
        }
        let remaining = length.saturating_sub(self.scratch.len());
        if remaining > 0 {
            let mut taken = (&mut self.reader).take(u64::try_from(remaining).ok()?);
            let read = timeout(frame_timeout, taken.read_to_end(&mut self.scratch)).await;
            if !matches!(read, Ok(Ok(n)) if n == remaining) {
                return None;
            }
        }
        Some(BodyRef::Scratch { len: length })
    }
}
