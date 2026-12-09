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

use super::super::budget::{Charge, Outbound, Permits};
use super::super::stop::{self, Stop};
use super::Outgoing;

/// Maximum `IoSlice` entries passed to one `write_vectored` call.
const MAX_IOVECS: usize = 64;

#[derive(Default)]
struct Lane {
    next: u64,
    held: BTreeMap<u64, (Vec<u8>, (Permits, Charge))>,
}

/// Per-lane ordering state with a hash-free fast path for lane 0.
#[derive(Default)]
struct Lanes {
    lane0: Lane,
    other: HashMap<u32, Lane>,
}

impl Lanes {
    fn get_mut(&mut self, lane: u32) -> &mut Lane {
        if lane == 0 {
            &mut self.lane0
        } else {
            self.other.entry(lane).or_default()
        }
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
    written: &mut Vec<(Permits, Charge)>,
) {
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

/// Writes every slice in `frames` without copying when `writer` supports
/// vectored I/O (plain TCP) or coalescing into `coalesce` otherwise (TLS).
async fn write_frames<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frames: &[Vec<u8>],
    coalesce: &mut Vec<u8>,
) -> io::Result<()> {
    match frames {
        [] => Ok(()),
        [single] => writer.write_all(single).await,
        many if !writer.is_write_vectored() => {
            coalesce.clear();
            let total: usize = many.iter().map(Vec::len).sum();
            coalesce.reserve(total);
            for frame in many {
                coalesce.extend_from_slice(frame);
            }
            writer.write_all(coalesce).await
        }
        many => write_vectored_all(writer, many).await,
    }
}

async fn write_vectored_all<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frames: &[Vec<u8>],
) -> io::Result<()> {
    let mut index = 0_usize;
    let mut offset = 0_usize;
    let mut slices = [IoSlice::new(&[]); MAX_IOVECS];
    while let Some(current) = frames.get(index) {
        let mut count = 0_usize;
        if let Some(first) = current.get(offset..)
            && !first.is_empty()
            && let Some(slot) = slices.get_mut(0)
        {
            *slot = IoSlice::new(first);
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
                count = count.saturating_add(1);
            }
            next_index = next_index.saturating_add(1);
        }
        let Some(active) = slices.get(..count) else {
            break;
        };
        let mut wrote = writer.write_vectored(active).await?;
        if wrote == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to write vectored frames",
            ));
        }
        while wrote > 0 {
            let Some(frame) = frames.get(index) else {
                break;
            };
            let rem = frame.len().saturating_sub(offset);
            if wrote >= rem {
                wrote = wrote.saturating_sub(rem);
                index = index.saturating_add(1);
                offset = 0;
            } else {
                offset = offset.saturating_add(wrote);
                wrote = 0;
            }
        }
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
    (send_timeout, outbound): (Duration, Arc<Outbound>),
    stop: Stop,
) {
    let closing = outbound.closing();
    let mut closed = Box::pin(wait_closed(closing));
    let mut told: Option<Told> = Some(Box::pin(stop.told()));
    let mut lanes = Lanes::default();
    let mut frames: Vec<Vec<u8>> = Vec::new();
    let mut coalesce: Vec<u8> = Vec::new();
    let mut written: Vec<(Permits, Charge)> = Vec::new();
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
            if !matches!(
                timeout(
                    send_timeout,
                    write_frames(&mut writer, &frames, &mut coalesce)
                )
                .await,
                Ok(Ok(()))
            ) {
                outbound.close();
                return;
            }
            frames.clear();
        }
        // Release the whole batch's outbound charge in one atomic update before
        // returning request/byte permits to the reader.
        let mut released = 0_u64;
        for (_, charge) in &mut written {
            released = released.saturating_add(charge.take_bytes());
        }
        outbound.release_batch(released);
        written.clear();
    }
}
