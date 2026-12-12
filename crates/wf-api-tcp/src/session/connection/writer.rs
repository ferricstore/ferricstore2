//! A connection's writer: replies in lane order, and the `GOAWAY` its
//! server's stop sends (ADR-033).

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::timeout;

use super::super::budget::{ConnBudget, Held};
use super::super::stop::{self, Stop};
use super::Outgoing;

/// Maximum `IoSlice` entries passed to one `write_vectored` call.
const MAX_IOVECS: usize = 64;
/// Capacity above which `coalesce` is released before parking idle.
const MAX_IDLE_COALESCE_CAP: usize = 4096;
/// Capacity above which `frames` and `written` are released before parking idle.
const MAX_IDLE_BATCH_CAP: usize = 32;

#[derive(Default)]
struct Lane {
    next: u64,
    held: BTreeMap<u64, (Vec<u8>, Held)>,
}

/// Inline lane slots covering the 16 default shard lanes `1..=16`.
const EXTRA_INLINE_LANES: usize = 16;

#[derive(Default)]
struct ExtraLanes {
    inline: [Lane; EXTRA_INLINE_LANES],
    other: HashMap<u32, Lane>,
}

/// Per-lane ordering state: lane 0 stays inline; lanes `1..=16` use a
/// lazily-boxed hash-free table and lanes `> 16` spill to a map.
#[derive(Default)]
pub(super) struct Lanes {
    lane0: Lane,
    extra: Option<Box<ExtraLanes>>,
}

impl Lanes {
    fn get_mut(&mut self, lane: u32) -> &mut Lane {
        if lane == 0 {
            return &mut self.lane0;
        }
        let extra = self.extra.get_or_insert_with(Box::default);
        usize::try_from(lane.saturating_sub(1))
            .ok()
            .and_then(|slot| extra.inline.get_mut(slot))
            .unwrap_or_else(|| extra.other.entry(lane).or_default())
    }

    #[cfg(test)]
    pub(super) fn has_extra(&self) -> bool {
        self.extra.is_some()
    }
}

/// What the writer does next.
enum Next {
    Reply(Outgoing),
    /// Tell the client to go within this grace.
    Go(Duration),
    End,
}

/// The grace once the server tells its clients to go.
type Told = Pin<Box<dyn Future<Output = Duration> + Send>>;

/// The next reply, once there is one; the end once the connection closed
/// or is set closing; the grace, once, when the server stops.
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

fn emit_frame(frame: Vec<u8>, held: Held, frames: &mut Vec<Vec<u8>>, written: &mut Vec<Held>) {
    if !frame.is_empty() {
        frames.push(frame);
    }
    written.push(held);
}

/// Adds `outgoing` to `frames` immediately when it is next on its lane,
/// holding out-of-order replies until earlier ones arrive.
pub(super) fn push_ordered(
    lanes: &mut Lanes,
    outgoing: Outgoing,
    frames: &mut Vec<Vec<u8>>,
    written: &mut Vec<Held>,
) {
    if outgoing.unsolicited {
        emit_frame(outgoing.frame, outgoing.held, frames, written);
        return;
    }
    let lane = lanes.get_mut(outgoing.lane);
    if outgoing.order == lane.next {
        emit_frame(outgoing.frame, outgoing.held, frames, written);
        lane.next = lane.next.saturating_add(1);
        while !lane.held.is_empty()
            && let Some((frame, held)) = lane.held.remove(&lane.next)
        {
            emit_frame(frame, held, frames, written);
            lane.next = lane.next.saturating_add(1);
        }
    } else {
        lane.held
            .insert(outgoing.order, (outgoing.frame, outgoing.held));
    }
}

/// Polls one vectored write building `IoSlice`s purely on the poll stack so the
/// 1 KiB array never bloats the enclosing task future.
fn poll_vectored_once<W: AsyncWrite + Unpin>(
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

enum WriteStart {
    Done,
    Failed,
    Single(usize),
    Coalesced(usize),
    Vectored(usize, usize),
}

fn poll_slice_once<W: AsyncWrite + Unpin>(
    writer: &mut W,
    cx: &mut std::task::Context<'_>,
    bytes: &[u8],
    wrap: fn(usize) -> WriteStart,
) -> WriteStart {
    match Pin::new(writer).poll_write(cx, bytes) {
        Poll::Ready(Ok(0) | Err(_)) => WriteStart::Failed,
        Poll::Ready(Ok(n)) if n >= bytes.len() => WriteStart::Done,
        Poll::Ready(Ok(n)) => wrap(n),
        Poll::Pending => wrap(0),
    }
}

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
                    WriteStart::Done
                } else {
                    WriteStart::Vectored(index, offset)
                }
            }
            Poll::Pending => WriteStart::Vectored(0, 0),
        },
    }
}

async fn write_frames_slow<W: AsyncWrite + Unpin>(
    writer: &mut W,
    (frames, coalesce): (&[Vec<u8>], &[u8]),
    rest: WriteStart,
    send_timeout: Duration,
) -> bool {
    let write = async {
        match rest {
            WriteStart::Done => Ok(()),
            WriteStart::Failed => Err(io::Error::from(io::ErrorKind::WriteZero)),
            WriteStart::Single(off) | WriteStart::Coalesced(off) => {
                let src = if matches!(rest, WriteStart::Single(_)) {
                    frames.first().map_or(&[][..], Vec::as_slice)
                } else {
                    coalesce
                };
                writer.write_all(src.get(off..).unwrap_or_default()).await
            }
            WriteStart::Vectored(idx, off) => write_vectored_rest(writer, frames, idx, off).await,
        }
    };
    matches!(timeout(send_timeout, write).await, Ok(Ok(())))
}

/// Writes every slice in `frames` without copying when `writer` supports
/// vectored I/O (plain TCP) or coalescing into `coalesce` otherwise (TLS),
/// avoiding `Instant::now()` and boxing when the first write completes synchronously.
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

fn advance_cursor(frames: &[Vec<u8>], index: &mut usize, offset: &mut usize, mut wrote: usize) {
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

/// Writes replies in lane order until the connection closes, a write is
/// not taken within `send_timeout`, or the connection is set closing; once
/// the server stops, the client is told to go (`GOAWAY`) and its replies
/// still follow.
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
        let (mut reqs, mut conn_bytes, mut node_bytes, mut out_bytes) =
            (0_usize, 0_usize, 0_usize, 0_u64);
        for held in &mut written {
            let (r, cb, nb, ob) = held.take_all();
            reqs = reqs.saturating_add(r);
            conn_bytes = conn_bytes.saturating_add(cb);
            node_bytes = node_bytes.saturating_add(nb);
            out_bytes = out_bytes.saturating_add(ob);
        }
        budget.release_batch(reqs, conn_bytes, node_bytes, out_bytes);
        written.clear();
    }
}
