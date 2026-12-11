//! Idle-waiting and first-byte read helpers for [`super::FrameReader`]:
//! releases temporarily grown read/scratch buffers and cached node budget
//! reserves before parking, and wakes immediately on server-wide auth watch
//! changes without per-connection 1-second polling timers.

use std::future::Future;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};
use tokio::sync::watch;
use tokio::time::timeout;

use super::super::super::budget::ConnBudget;
use super::super::SESSION_CHECK;
use super::INITIAL_READ_BUF_BYTES;

/// Polls `reader` once without arming a Tokio timer; returns `Some(n)` if data
/// or EOF/error was immediately ready, `None` if it returned `Poll::Pending`.
pub(super) async fn try_read_now<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut [u8],
) -> Option<usize> {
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

fn shrink_idle_buffers(buf: &mut Vec<u8>, scratch: &mut Vec<u8>) {
    if buf.len() > INITIAL_READ_BUF_BYTES || buf.capacity() > INITIAL_READ_BUF_BYTES {
        buf.truncate(INITIAL_READ_BUF_BYTES);
        buf.shrink_to(INITIAL_READ_BUF_BYTES);
    }
    if scratch.is_empty() && scratch.capacity() > 0 {
        scratch.shrink_to(0);
    }
}

enum FirstEvent {
    Read(std::io::Result<usize>),
    Auth(Result<(), watch::error::RecvError>),
    Idle,
}

async fn wait_first_event<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut [u8],
    auth_watch: &mut watch::Receiver<u64>,
    mut sleep: Pin<&mut tokio::time::Sleep>,
) -> FirstEvent {
    let mut auth = Box::pin(auth_watch.changed());
    std::future::poll_fn(|cx| {
        let mut read_buf = ReadBuf::new(buf);
        if let Poll::Ready(res) = Pin::new(&mut *reader).poll_read(cx, &mut read_buf) {
            return Poll::Ready(FirstEvent::Read(res.map(|()| read_buf.filled().len())));
        }
        if let Poll::Ready(res) = auth.as_mut().poll(cx) {
            return Poll::Ready(FirstEvent::Auth(res));
        }
        if sleep.as_mut().poll(cx).is_ready() {
            return Poll::Ready(FirstEvent::Idle);
        }
        Poll::Pending
    })
    .await
}

async fn read_first_watched<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut [u8],
    (idle, budget): (Duration, &ConnBudget),
    holds: &mut impl FnMut() -> bool,
    auth_watch: &mut watch::Receiver<u64>,
) -> usize {
    let idle_wait = idle.max(Duration::from_millis(1));
    let mut sleep = Box::pin(tokio::time::sleep(idle_wait));
    loop {
        match wait_first_event(reader, buf, auth_watch, sleep.as_mut()).await {
            FirstEvent::Read(read) => return read.unwrap_or(0),
            FirstEvent::Auth(Ok(())) => {
                if !holds() {
                    return 0;
                }
            }
            FirstEvent::Auth(Err(_)) => {
                if !holds() {
                    return 0;
                }
                return read_first_polling(reader, buf, (idle, budget), holds).await;
            }
            FirstEvent::Idle => {
                if !holds() || budget.idle() {
                    return 0;
                }
                sleep.as_mut().set(tokio::time::sleep(idle_wait));
            }
        }
    }
}

async fn read_first_polling<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut [u8],
    (idle, budget): (Duration, &ConnBudget),
    holds: &mut impl FnMut() -> bool,
) -> usize {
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

/// Reads at least one byte (and up to `buf.len()`) into an empty `buf`,
/// returning 0 once the client closed, was idle past `idle` with nothing in
/// flight, or `holds` says its session no longer holds.
pub(super) async fn read_first<R: AsyncRead + Unpin>(
    reader: &mut R,
    (buf, scratch): (&mut Vec<u8>, &mut Vec<u8>),
    (idle, budget): (Duration, &ConnBudget),
    holds: &mut impl FnMut() -> bool,
    auth_watch: Option<&mut watch::Receiver<u64>>,
) -> usize {
    if let Some(got) = try_read_now(reader, buf).await {
        return got;
    }
    shrink_idle_buffers(buf, scratch);
    budget.release_idle_reserves();
    if let Some(auth_watch) = auth_watch {
        read_first_watched(reader, buf, (idle, budget), holds, auth_watch).await
    } else {
        read_first_polling(reader, buf, (idle, budget), holds).await
    }
}
