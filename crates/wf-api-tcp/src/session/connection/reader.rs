//! Buffered FSNP frame reader: amortizes TCP `read()` syscalls, Tokio timers,
//! and body allocations across pipelined frames while preserving exact idle,
//! frame-assembly, and session-check timeouts.

use std::future::Future;
use std::pin::Pin;
use std::task::Poll;
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};
use tokio::time::timeout;

use crate::frame::{HEADER_LEN, Header};

use super::super::budget::ConnBudget;
use super::{BODY_CHUNK, SESSION_CHECK, unless_closing_pinned};

/// User-space read buffer size; holds multiple typical FSNP frames per read.
const READ_BUF_BYTES: usize = 64 * 1024;
/// Scratch buffer capacity above which it is shrunk after a large frame.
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

impl<R: AsyncRead + Unpin> FrameReader<R> {
    pub(super) fn new(reader: R) -> Self {
        Self {
            reader,
            buf: vec![0_u8; READ_BUF_BYTES],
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

    /// Reads the next 24-byte FSNP header, waiting up to `idle` while empty
    /// and nothing is in flight, and up to `frame_timeout` once the first byte
    /// has arrived.
    pub(super) async fn read_header(
        &mut self,
        (idle, frame_timeout): (Duration, Duration),
        budget: &ConnBudget,
        holds: &mut impl FnMut() -> bool,
        closed: &mut Pin<Box<impl Future<Output = ()>>>,
    ) -> Option<Header> {
        if self.available() == 0 {
            self.pos = 0;
            self.end = 0;
            let got = unless_closing_pinned(
                read_first(&mut self.reader, &mut self.buf, (idle, budget), holds),
                closed.as_mut(),
            )
            .await?;
            if got == 0 {
                return None;
            }
            self.end = got;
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
        if length <= self.buf.len() {
            if self.available() < length && !self.fill_at_least(length, frame_timeout).await {
                return None;
            }
            let start = self.pos;
            let end = start.saturating_add(length);
            return Some(BodyRef::Buffered { start, end });
        }
        self.read_large_body(length, frame_timeout).await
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

    async fn fill_at_least(&mut self, needed: usize, frame_timeout: Duration) -> bool {
        if self.buf.len().saturating_sub(self.pos) < needed {
            self.compact();
        }
        let mut deadline: Option<Option<Instant>> = None;
        while self.available() < needed {
            let Some(tail) = self.buf.get_mut(self.end..) else {
                return false;
            };
            match try_read_now(&mut self.reader, tail).await {
                Some(0) => return false,
                Some(got) => {
                    self.end = self.end.saturating_add(got);
                    continue;
                }
                None => {}
            }
            let at = *deadline.get_or_insert_with(|| Instant::now().checked_add(frame_timeout));
            let left = at.map_or(frame_timeout, |at| {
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
                Ok(Ok(n)) => self.end = self.end.saturating_add(n),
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

/// Polls `reader` once without arming a Tokio timer; returns `Some(n)` if data
/// or EOF/error was immediately ready, `None` if it returned `Poll::Pending`.
async fn try_read_now<R: AsyncRead + Unpin>(reader: &mut R, buf: &mut [u8]) -> Option<usize> {
    std::future::poll_fn(|cx| {
        let mut read_buf = ReadBuf::new(buf);
        match Pin::new(&mut *reader).poll_read(cx, &mut read_buf) {
            Poll::Ready(Ok(())) => Poll::Ready(Some(read_buf.filled().len())),
            Poll::Ready(Err(_)) => Poll::Ready(Some(0)),
            Poll::Pending => Poll::Ready(None),
        }
    })
    .await
}

/// Reads at least one byte (and up to `buf.len()`) into an empty `buf`,
/// returning 0 once the client closed, was idle past `idle` with nothing in
/// flight, or `holds` says its session no longer holds.
async fn read_first<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut [u8],
    (idle, budget): (Duration, &ConnBudget),
    holds: &mut impl FnMut() -> bool,
) -> usize {
    if let Some(got) = try_read_now(reader, buf).await {
        return got;
    }
    let mut waited = Duration::ZERO;
    loop {
        let tick = SESSION_CHECK
            .min(idle.saturating_sub(waited))
            .max(Duration::from_millis(1));
        if let Ok(read) = timeout(tick, reader.read(buf)).await {
            return read.unwrap_or(0);
        }
        if !holds() {
            return 0;
        }
        waited = waited.saturating_add(tick);
        if waited >= idle {
            if budget.idle() {
                return 0;
            }
            waited = Duration::ZERO;
        }
    }
}
