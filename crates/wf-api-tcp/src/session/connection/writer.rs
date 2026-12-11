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
use tokio::sync::watch;
use tokio::time::timeout;

use super::super::budget::{ConnBudget, Held};
use super::super::stop::{self, Stop};
use super::Outgoing;

/// Maximum `IoSlice` entries passed to one `write_vectored` call.
const MAX_IOVECS: usize = 64;

#[derive(Default)]
struct Lane {
    next: u64,
    held: BTreeMap<u64, (Vec<u8>, Held)>,
}

/// Inline lane slots covering lane 0 plus the 16 default shard lanes `1..=16`.
const INLINE_LANES: usize = 17;

/// Per-lane ordering state with a hash-free fast path for lanes `0..=16`.
struct Lanes {
    inline: [Lane; INLINE_LANES],
    other: HashMap<u32, Lane>,
}

impl Default for Lanes {
    fn default() -> Self {
        Self {
            inline: std::array::from_fn(|_| Lane::default()),
            other: HashMap::new(),
        }
    }
}

impl Lanes {
    fn get_mut(&mut self, lane: u32) -> &mut Lane {
        usize::try_from(lane)
            .ok()
            .and_then(|slot| self.inline.get_mut(slot))
            .unwrap_or_else(|| self.other.entry(lane).or_default())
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
async fn next(
    replies: &mut UnboundedReceiver<Outgoing>,
    closed: &mut Pin<Box<impl Future<Output = ()>>>,
    told: &mut Option<Told>,
) -> Next {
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
    .await
}

/// Adds `outgoing` to `frames` immediately when it is next on its lane,
/// holding out-of-order replies until earlier ones arrive.
fn push_ordered(
    lanes: &mut Lanes,
    outgoing: Outgoing,
    frames: &mut Vec<Vec<u8>>,
    written: &mut Vec<Held>,
) {
    if outgoing.unsolicited {
        if !outgoing.frame.is_empty() {
            frames.push(outgoing.frame);
        }
        written.push(outgoing.held);
        return;
    }
    let lane = lanes.get_mut(outgoing.lane);
    if outgoing.order == lane.next {
        if !outgoing.frame.is_empty() {
            frames.push(outgoing.frame);
        }
        written.push(outgoing.held);
        lane.next = lane.next.saturating_add(1);
        while !lane.held.is_empty()
            && let Some((frame, held)) = lane.held.remove(&lane.next)
        {
            if !frame.is_empty() {
                frames.push(frame);
            }
            written.push(held);
            lane.next = lane.next.saturating_add(1);
        }
    } else {
        lane.held
            .insert(outgoing.order, (outgoing.frame, outgoing.held));
    }
}

/// Attempts one immediate write of `bytes`, returning `Some(Ok(n))` or
/// `Some(Err(e))` on readiness and `None` on `Poll::Pending`.
async fn try_write_once<W: AsyncWrite + Unpin>(
    writer: &mut W,
    bytes: &[u8],
) -> Option<io::Result<usize>> {
    std::future::poll_fn(|cx| match Pin::new(&mut *writer).poll_write(cx, bytes) {
        Poll::Ready(res) => Poll::Ready(Some(res)),
        Poll::Pending => Poll::Ready(None),
    })
    .await
}

/// Attempts one immediate vectored write of `slices`.
async fn try_write_vectored_once<W: AsyncWrite + Unpin>(
    writer: &mut W,
    slices: &[IoSlice<'_>],
) -> Option<io::Result<usize>> {
    std::future::poll_fn(
        |cx| match Pin::new(&mut *writer).poll_write_vectored(cx, slices) {
            Poll::Ready(res) => Poll::Ready(Some(res)),
            Poll::Pending => Poll::Ready(None),
        },
    )
    .await
}

/// Writes `bytes` completely, skipping `tokio::time::timeout` (`Instant::now`)
/// when the first non-blocking poll writes the entire slice.
async fn write_all_timed<W: AsyncWrite + Unpin>(
    writer: &mut W,
    bytes: &[u8],
    send_timeout: Duration,
) -> bool {
    let mut offset = 0_usize;
    if let Some(res) = try_write_once(writer, bytes).await {
        match res {
            Ok(0) | Err(_) => return false,
            Ok(n) if n >= bytes.len() => return true,
            Ok(n) => offset = n,
        }
    }
    let rest = bytes.get(offset..).unwrap_or_default();
    matches!(
        timeout(send_timeout, writer.write_all(rest)).await,
        Ok(Ok(()))
    )
}

/// Writes every slice in `frames` without copying when `writer` supports
/// vectored I/O (plain TCP) or coalescing into `coalesce` otherwise (TLS),
/// avoiding `Instant::now()` when the first write completes synchronously.
async fn write_frames_timed<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frames: &[Vec<u8>],
    coalesce: &mut Vec<u8>,
    send_timeout: Duration,
) -> bool {
    match frames {
        [] => true,
        [single] => write_all_timed(writer, single, send_timeout).await,
        many if !writer.is_write_vectored() => {
            coalesce.clear();
            let total: usize = many.iter().map(Vec::len).sum();
            coalesce.reserve(total);
            for frame in many {
                coalesce.extend_from_slice(frame);
            }
            write_all_timed(writer, coalesce, send_timeout).await
        }
        many => write_vectored_timed(writer, many, send_timeout).await,
    }
}

fn fill_iovecs<'a>(
    frames: &'a [Vec<u8>],
    index: usize,
    offset: usize,
    slices: &mut [IoSlice<'a>; MAX_IOVECS],
) -> (usize, usize) {
    let mut count = 0_usize;
    let mut total = 0_usize;
    if let Some(first) = frames.get(index).and_then(|frame| frame.get(offset..))
        && !first.is_empty()
        && let Some(slot) = slices.get_mut(0)
    {
        *slot = IoSlice::new(first);
        total = total.saturating_add(first.len());
        count = 1;
    }
    let mut next_index = index.saturating_add(1);
    while count < MAX_IOVECS
        && let Some(frame) = frames.get(next_index)
    {
        if !frame.is_empty()
            && let Some(slot) = slices.get_mut(count)
        {
            *slot = IoSlice::new(frame);
            total = total.saturating_add(frame.len());
            count = count.saturating_add(1);
        }
        next_index = next_index.saturating_add(1);
    }
    (count, total)
}

fn advance_cursor(frames: &[Vec<u8>], index: &mut usize, offset: &mut usize, mut wrote: usize) {
    while wrote > 0 {
        let Some(frame) = frames.get(*index) else {
            break;
        };
        let rem = frame.len().saturating_sub(*offset);
        if wrote >= rem {
            wrote = wrote.saturating_sub(rem);
            *index = index.saturating_add(1);
            *offset = 0;
        } else {
            *offset = offset.saturating_add(wrote);
            wrote = 0;
        }
    }
}

async fn write_vectored_timed<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frames: &[Vec<u8>],
    send_timeout: Duration,
) -> bool {
    let mut index = 0_usize;
    let mut offset = 0_usize;
    let mut slices = [IoSlice::new(&[]); MAX_IOVECS];
    let (count, batch_bytes) = fill_iovecs(frames, index, offset, &mut slices);
    if count == 0 {
        return true;
    }
    if let Some(active) = slices.get(..count)
        && let Some(res) = try_write_vectored_once(writer, active).await
    {
        match res {
            Ok(0) | Err(_) => return false,
            Ok(wrote) => {
                advance_cursor(frames, &mut index, &mut offset, wrote);
                if wrote >= batch_bytes && index >= frames.len() {
                    return true;
                }
            }
        }
    }
    matches!(
        timeout(
            send_timeout,
            write_vectored_rest(writer, frames, index, offset)
        )
        .await,
        Ok(Ok(()))
    )
}

async fn write_vectored_rest<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frames: &[Vec<u8>],
    mut index: usize,
    mut offset: usize,
) -> io::Result<()> {
    let mut slices = [IoSlice::new(&[]); MAX_IOVECS];
    while frames.get(index).is_some() {
        let (count, _) = fill_iovecs(frames, index, offset, &mut slices);
        let Some(active) = slices.get(..count) else {
            break;
        };
        let wrote = writer.write_vectored(active).await?;
        if wrote == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to write vectored frames",
            ));
        }
        advance_cursor(frames, &mut index, &mut offset, wrote);
    }
    Ok(())
}

async fn wait_closed(mut closing: watch::Receiver<bool>) {
    let _closed = closing.wait_for(|closing| *closing).await;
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
    let closing = budget.closing();
    let mut closed = Box::pin(wait_closed(closing));
    let mut told: Option<Told> = Some(Box::pin(stop.told()));
    let mut lanes = Lanes::default();
    let mut frames: Vec<Vec<u8>> = Vec::new();
    let mut coalesce: Vec<u8> = Vec::new();
    let mut written: Vec<Held> = Vec::new();
    loop {
        let event = match replies.try_recv() {
            Ok(first) => Next::Reply(first),
            Err(_) => next(&mut replies, &mut closed, &mut told).await,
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
