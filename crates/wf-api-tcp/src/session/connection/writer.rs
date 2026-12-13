//! A connection's writer: replies in lane order, and the `GOAWAY` its
//! server's stop sends (ADR-033).

#[cfg(test)]
use std::future::Future;
use std::io::{self, IoSlice};
use std::pin::Pin;
#[cfg(test)]
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use tokio::io::AsyncWrite;
#[cfg(test)]
use tokio::io::AsyncWriteExt;
#[cfg(test)]
use tokio::sync::mpsc::UnboundedReceiver;
#[cfg(test)]
use tokio::time::timeout;

use super::super::budget::{ConnBudget, Held};
#[cfg(test)]
use super::super::stop::{self, Stop};
#[cfg(test)]
use super::Outgoing;

mod lanes;

pub(super) use lanes::{Lanes, push_ordered};

/// Maximum `IoSlice` entries passed to one `write_vectored` call.
const MAX_IOVECS: usize = 64;
/// Capacity above which `coalesce` is released before parking idle.
const MAX_IDLE_COALESCE_CAP: usize = 4096;
/// Capacity above which `frames` and `written` are released before parking idle.
const MAX_IDLE_BATCH_CAP: usize = 32;

/// What the writer does next.
#[cfg(test)]
enum Next {
    Reply(Outgoing),
    /// Tell the client to go within this grace.
    Go(Duration),
    End,
}

pub(super) type Told = Pin<Box<dyn std::future::Future<Output = Duration> + Send>>;

/// The next reply, once there is one; the end once the connection closed
/// or is set closing; the grace, once, when the server stops.
#[cfg(test)]
fn next<'a>(
    replies: &'a mut UnboundedReceiver<Outgoing>,
    closed: &'a mut Pin<Box<impl Future<Output = ()>>>,
    told: &'a mut Option<Told>,
) -> impl Future<Output = Next> + 'a {
    std::future::poll_fn(|context| {
        if let Poll::Ready(reply) = replies.poll_recv(context) {
            return Poll::Ready(reply.map_or(Next::End, Next::Reply));
        }
        if closed.as_mut().poll(context).is_ready() {
            return Poll::Ready(Next::End);
        }
        match told.as_mut().map(|told| told.as_mut().poll(context)) {
            Some(Poll::Ready(grace)) => Poll::Ready(Next::Go(grace)),
            _ => Poll::Pending,
        }
    })
}

/// Polls one vectored write building `IoSlice`s purely on the poll stack so the
/// 1 KiB array never bloats the enclosing task future.
pub(super) fn poll_vectored_once<W: AsyncWrite + Unpin>(
    writer: &mut W,
    cx: &mut std::task::Context<'_>,
    frames: &[Vec<u8>],
    index: usize,
    offset: usize,
) -> Poll<(usize, io::Result<usize>)> {
    let mut slices = [IoSlice::new(&[]); MAX_IOVECS];
    let (count, batch_bytes) = fill_iovecs(frames, index, offset, &mut slices);
    if count == 0 {
        return Poll::Ready((0, Ok(0)));
    }
    let active = slices.get(..count).unwrap_or_default();
    Pin::new(writer)
        .poll_write_vectored(cx, active)
        .map(|res| (batch_bytes, res))
}

#[cfg(test)]
enum WriteStart {
    Done,
    Flush,
    Failed,
    Single(usize),
    Coalesced(usize),
    Vectored(usize, usize),
}

#[cfg(test)]
fn poll_flush_once<W: AsyncWrite + Unpin>(
    writer: &mut W,
    cx: &mut std::task::Context<'_>,
) -> WriteStart {
    match Pin::new(writer).poll_flush(cx) {
        Poll::Ready(Ok(())) => WriteStart::Done,
        Poll::Ready(Err(_)) => WriteStart::Failed,
        Poll::Pending => WriteStart::Flush,
    }
}

#[cfg(test)]
fn poll_slice_once<W: AsyncWrite + Unpin>(
    writer: &mut W,
    cx: &mut std::task::Context<'_>,
    bytes: &[u8],
    wrap: fn(usize) -> WriteStart,
) -> WriteStart {
    match Pin::new(&mut *writer).poll_write(cx, bytes) {
        Poll::Ready(Ok(0) | Err(_)) => WriteStart::Failed,
        Poll::Ready(Ok(n)) if n >= bytes.len() => poll_flush_once(writer, cx),
        Poll::Ready(Ok(n)) => wrap(n),
        Poll::Pending => wrap(0),
    }
}

#[cfg(test)]
fn poll_write_frames_once<W: AsyncWrite + Unpin>(
    writer: &mut W,
    cx: &mut std::task::Context<'_>,
    frames: &[Vec<u8>],
    coalesce: &mut Vec<u8>,
) -> WriteStart {
    match frames {
        [] => WriteStart::Done,
        [single] => poll_slice_once(writer, cx, single, WriteStart::Single),
        many if !writer.is_write_vectored() => {
            coalesce.clear();
            coalesce.reserve(many.iter().map(Vec::len).sum());
            for frame in many {
                coalesce.extend_from_slice(frame);
            }
            poll_slice_once(writer, cx, coalesce, WriteStart::Coalesced)
        }
        many => match poll_vectored_once(writer, cx, many, 0, 0) {
            Poll::Ready((0, _)) => WriteStart::Done,
            Poll::Ready((_, Ok(0) | Err(_))) => WriteStart::Failed,
            Poll::Ready((batch_bytes, Ok(wrote))) => {
                let (mut index, mut offset) = (0_usize, 0_usize);
                advance_cursor(many, &mut index, &mut offset, wrote);
                if wrote >= batch_bytes && index >= many.len() {
                    poll_flush_once(writer, cx)
                } else {
                    WriteStart::Vectored(index, offset)
                }
            }
            Poll::Pending => WriteStart::Vectored(0, 0),
        },
    }
}

#[cfg(test)]
async fn write_frames_slow<W: AsyncWrite + Unpin>(
    writer: &mut W,
    (frames, coalesce): (&[Vec<u8>], &[u8]),
    rest: WriteStart,
    send_timeout: Duration,
) -> bool {
    let write = async {
        match rest {
            WriteStart::Done => Ok(()),
            WriteStart::Flush => writer.flush().await,
            WriteStart::Failed => Err(io::Error::from(io::ErrorKind::WriteZero)),
            WriteStart::Single(off) | WriteStart::Coalesced(off) => {
                let src = if matches!(rest, WriteStart::Single(_)) {
                    frames.first().map_or(&[][..], Vec::as_slice)
                } else {
                    coalesce
                };
                writer.write_all(src.get(off..).unwrap_or_default()).await?;
                writer.flush().await
            }
            WriteStart::Vectored(idx, off) => {
                write_vectored_rest(writer, frames, idx, off).await?;
                writer.flush().await
            }
        }
    };
    matches!(timeout(send_timeout, write).await, Ok(Ok(())))
}

/// Writes every slice in `frames` without copying when `writer` supports
/// vectored I/O (plain TCP) or coalescing into `coalesce` otherwise (TLS),
/// avoiding `Instant::now()` and boxing when the first write completes synchronously.
#[cfg(test)]
async fn write_frames_timed<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frames: &[Vec<u8>],
    coalesce: &mut Vec<u8>,
    send_timeout: Duration,
) -> bool {
    let start = std::future::poll_fn(|cx| {
        Poll::Ready(poll_write_frames_once(writer, cx, frames, coalesce))
    })
    .await;
    match start {
        WriteStart::Done => true,
        WriteStart::Failed => false,
        rest => {
            Box::pin(write_frames_slow(
                writer,
                (frames, coalesce),
                rest,
                send_timeout,
            ))
            .await
        }
    }
}

fn fill_iovecs<'a>(
    frames: &'a [Vec<u8>],
    index: usize,
    offset: usize,
    slices: &mut [IoSlice<'a>; MAX_IOVECS],
) -> (usize, usize) {
    let (mut count, mut total) = (0_usize, 0_usize);
    for (i, frame) in frames.get(index..).unwrap_or_default().iter().enumerate() {
        let slice = if i == 0 {
            frame.get(offset..).unwrap_or_default()
        } else {
            frame.as_slice()
        };
        if !slice.is_empty() {
            let Some(slot) = slices.get_mut(count) else {
                break;
            };
            *slot = IoSlice::new(slice);
            total = total.saturating_add(slice.len());
            count = count.saturating_add(1);
        }
    }
    (count, total)
}

pub(super) fn advance_cursor(
    frames: &[Vec<u8>],
    index: &mut usize,
    offset: &mut usize,
    mut wrote: usize,
) {
    while let Some(frame) = frames.get(*index).filter(|_| wrote > 0) {
        let rem = frame.len().saturating_sub(*offset);
        if wrote >= rem {
            wrote = wrote.saturating_sub(rem);
            *index = index.saturating_add(1);
            *offset = 0;
        } else {
            *offset = offset.saturating_add(wrote);
            break;
        }
    }
}

#[cfg(test)]
async fn write_vectored_rest<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frames: &[Vec<u8>],
    mut index: usize,
    mut offset: usize,
) -> io::Result<()> {
    while frames.get(index).is_some() {
        let wrote = std::future::poll_fn(|cx| {
            poll_vectored_once(writer, cx, frames, index, offset).map(|(_, res)| res)
        })
        .await?;
        if wrote == 0 {
            return Err(io::Error::from(io::ErrorKind::WriteZero));
        }
        advance_cursor(frames, &mut index, &mut offset, wrote);
    }
    Ok(())
}

pub(super) fn shrink_idle_writer_vecs(
    frames: &mut Vec<Vec<u8>>,
    coalesce: &mut Vec<u8>,
    written: &mut Vec<Held>,
) {
    if !frames.is_empty() || !written.is_empty() {
        return;
    }
    if frames.capacity() > MAX_IDLE_BATCH_CAP {
        frames.shrink_to(0);
    }
    coalesce.clear();
    if coalesce.capacity() > MAX_IDLE_COALESCE_CAP {
        coalesce.shrink_to(0);
    }
    if written.capacity() > MAX_IDLE_BATCH_CAP {
        written.shrink_to(0);
    }
}

/// Releases accumulated inbound permits and outbound bytes for a batch.
pub(super) fn release_written(budget: &ConnBudget, written: &mut Vec<Held>) {
    let (mut reqs, mut conn_bytes, mut node_bytes, mut out_bytes) =
        (0_usize, 0_usize, 0_usize, 0_u64);
    for held in written.iter_mut() {
        let (r, cb, nb, ob) = held.take_all();
        reqs = reqs.saturating_add(r);
        conn_bytes = conn_bytes.saturating_add(cb);
        node_bytes = node_bytes.saturating_add(nb);
        out_bytes = out_bytes.saturating_add(ob);
    }
    budget.release_batch(reqs, conn_bytes, node_bytes, out_bytes);
    written.clear();
}

/// Writes replies in lane order until closed, timed out, or closing; once the
/// server stops, sends `GOAWAY` and drains remaining replies.
#[cfg(test)]
pub(super) async fn write_loop<W: AsyncWrite + Unpin>(
    mut writer: W,
    mut replies: UnboundedReceiver<Outgoing>,
    (send_timeout, budget): (Duration, Arc<ConnBudget>),
    stop: Stop,
) {
    let mut closed = Box::pin(super::wait_closed(budget.closing()));
    let mut told: Option<Told> = Some(Box::pin(stop.told()));
    let (mut lanes, mut frames, mut coalesce, mut written) =
        (Lanes::default(), Vec::new(), Vec::new(), Vec::new());
    loop {
        let event = if let Ok(first) = replies.try_recv() {
            Next::Reply(first)
        } else {
            shrink_idle_writer_vecs(&mut frames, &mut coalesce, &mut written);
            next(&mut replies, &mut closed, &mut told).await
        };
        match event {
            Next::End => return,
            Next::Go(grace) => {
                told = None;
                let frame = stop::goaway(grace);
                if !frame.is_empty() {
                    frames.push(frame);
                }
            }
            Next::Reply(first) => {
                push_ordered(&mut lanes, first, &mut frames, &mut written);
                while let Ok(more) = replies.try_recv() {
                    push_ordered(&mut lanes, more, &mut frames, &mut written);
                }
            }
        }
        if !frames.is_empty() {
            if !write_frames_timed(&mut writer, &frames, &mut coalesce, send_timeout).await {
                budget.close();
                return;
            }
            frames.clear();
        }
        release_written(&budget, &mut written);
    }
}
