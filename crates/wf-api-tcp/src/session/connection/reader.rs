//! Buffered FSNP frame reader over one connection's [`AsyncRead`] half.

#[cfg(test)]
use std::future::Future;
#[cfg(test)]
use std::pin::Pin;
#[cfg(test)]
use std::task::Poll;
#[cfg(test)]
use std::time::{Duration, Instant};

#[cfg(test)]
use tokio::io::{AsyncRead, AsyncReadExt};
#[cfg(test)]
use tokio::sync::watch;
#[cfg(test)]
use tokio::time::timeout;

#[cfg(test)]
use crate::frame::{HEADER_LEN, Header};

#[cfg(test)]
use super::super::budget::ConnBudget;

mod buf;
mod idle;
#[cfg(test)]
mod tests;

#[cfg(test)]
use buf::ACTIVE_READ_BUF_BYTES;
use buf::IDLE_READ_BUF_BYTES;
pub(super) use buf::{BodyRef, FillNow, FrameBuf, MAX_READ_BUF_BYTES};

/// A reusable buffered reader over one connection's [`AsyncRead`] half.
#[cfg(test)]
pub(super) struct FrameReader<R> {
    reader: R,
    state: FrameBuf,
}

#[cfg(test)]
impl<R: AsyncRead + Unpin> FrameReader<R> {
    pub(super) fn new(reader: R, auth_watch: Option<watch::Receiver<u64>>) -> Self {
        Self {
            reader,
            state: FrameBuf::new(auth_watch),
        }
    }

    pub(super) const fn buf_mut(&mut self) -> &mut FrameBuf {
        &mut self.state
    }

    pub(super) fn peek_complete_buffered(&self) -> Option<Result<(Header, usize), ()>> {
        self.state.peek_complete_buffered()
    }

    pub(super) fn take_complete_buffered(&mut self, length: usize) -> BodyRef {
        self.state.take_complete_buffered(length)
    }

    #[cfg(test)]
    pub(super) fn body_slice(&self, body: &BodyRef) -> &[u8] {
        self.state.body_slice(body)
    }

    #[cfg(test)]
    pub(super) fn release_body(&mut self, body: BodyRef) {
        self.state.release_body(body);
    }

    /// Reads the next 24-byte FSNP header, waiting up to `idle` while empty
    /// and nothing is in flight, and up to `frame_timeout` once the first byte
    /// has arrived.
    pub(super) async fn read_header(
        &mut self,
        (idle, frame_timeout): (Duration, Duration),
        (budget, extra_idle_cap): (&ConnBudget, bool),
        (holds, on_idle): (&mut impl FnMut() -> bool, &mut impl FnMut()),
        closed: &mut Pin<Box<impl Future<Output = ()>>>,
    ) -> Option<Header> {
        if self.state.available() == 0 {
            self.state.pos = 0;
            self.state.end = 0;
            let read = idle::wait_first_byte(
                &mut self.reader,
                (&mut self.state.buf, &mut self.state.scratch),
                &mut self.state.idle,
                (idle, budget, extra_idle_cap),
                (holds, on_idle),
                closed,
            )
            .await?;
            self.state.record_read(read);
            if read == 0 {
                return None;
            }
        }
        if self.state.available() < HEADER_LEN
            && !self.fill_at_least(HEADER_LEN, frame_timeout).await
        {
            return None;
        }
        self.state.take_header_buffered()
    }

    /// Reads `length` body bytes within `frame_timeout`, borrowing from the
    /// internal buffer when possible or reusing `scratch` for large frames.
    pub(super) async fn read_body(
        &mut self,
        length: usize,
        frame_timeout: Duration,
    ) -> Option<BodyRef> {
        if length == 0 {
            return Some(self.state.take_buffered_body(0));
        }
        if length <= MAX_READ_BUF_BYTES {
            self.state.prepare_buffered(length);
            if self.state.available() < length && !self.fill_at_least(length, frame_timeout).await {
                return None;
            }
            return Some(self.state.take_buffered_body(length));
        }
        Box::pin(self.read_large_body(length, frame_timeout)).await
    }

    async fn fill_at_least(&mut self, needed: usize, frame_timeout: Duration) -> bool {
        if self.state.buf.len().saturating_sub(self.state.pos) < needed {
            self.state.compact();
        }
        let step = std::future::poll_fn(|cx| {
            Poll::Ready(self.state.poll_fill_now(&mut self.reader, cx, needed))
        })
        .await;
        match step {
            FillNow::Done => true,
            FillNow::Eof => false,
            FillNow::Pending => Box::pin(self.fill_at_least_slow(needed, frame_timeout)).await,
        }
    }

    async fn fill_at_least_slow(&mut self, needed: usize, frame_timeout: Duration) -> bool {
        let deadline = Instant::now().checked_add(frame_timeout);
        while self.state.available() < needed {
            let left = deadline.map_or(frame_timeout, |at| {
                at.saturating_duration_since(Instant::now())
            });
            if left.is_zero() {
                return false;
            }
            let Some(tail) = self.state.buf.get_mut(self.state.end..) else {
                return false;
            };
            match timeout(left, self.reader.read(tail)).await {
                Ok(Ok(0) | Err(_)) | Err(_) => return false,
                Ok(Ok(n)) => self.state.record_read(n),
            }
        }
        true
    }

    async fn read_large_body(&mut self, length: usize, frame_timeout: Duration) -> Option<BodyRef> {
        self.state.prime_scratch(length);
        let remaining = length.saturating_sub(self.state.scratch.len());
        if remaining > 0 {
            let mut taken = (&mut self.reader).take(u64::try_from(remaining).ok()?);
            let read = timeout(frame_timeout, taken.read_to_end(&mut self.state.scratch)).await;
            if !matches!(read, Ok(Ok(n)) if n == remaining) {
                return None;
            }
        }
        Some(BodyRef::Scratch { len: length })
    }
}
