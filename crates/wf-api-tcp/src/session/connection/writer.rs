//! A connection's writer: replies in lane order, and the `GOAWAY` its
//! server's stop sends (ADR-033).

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::watch;
use tokio::time::timeout;

use super::super::budget::{Charge, Outbound};
use super::super::stop::{self, Stop};
use super::{Outgoing, Permits};

#[derive(Default)]
struct Lane {
    next: u64,
    held: BTreeMap<u64, (Vec<u8>, (Permits, Charge))>,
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
    closing: &mut watch::Receiver<bool>,
    told: &mut Option<Told>,
) -> Next {
    let mut closed = Box::pin(closing.wait_for(|closing| *closing));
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

/// Adds the frames of `ready` that are next on their lanes to `buffer`,
/// holding the others until the replies before them came.
fn order(
    lanes: &mut HashMap<u32, Lane>,
    ready: Vec<Outgoing>,
    (buffer, written): (&mut Vec<u8>, &mut Vec<(Permits, Charge)>),
) {
    for outgoing in ready {
        let lane = lanes.entry(outgoing.lane).or_default();
        lane.held
            .insert(outgoing.order, (outgoing.frame, outgoing.held));
        while let Some((frame, held)) = lane.held.remove(&lane.next) {
            buffer.extend_from_slice(&frame);
            written.push(held);
            lane.next = lane.next.saturating_add(1);
        }
    }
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
    let mut closing = outbound.closing();
    let mut told: Option<Told> = Some(Box::pin(stop.told()));
    let mut lanes: HashMap<u32, Lane> = HashMap::new();
    let mut buffer = Vec::new();
    let mut written: Vec<(Permits, Charge)> = Vec::new();
    loop {
        match next(&mut replies, &mut closing, &mut told).await {
            Next::End => return,
            Next::Go(grace) => {
                told = None;
                buffer.extend_from_slice(&stop::goaway(grace));
            }
            Next::Reply(first) => {
                let mut ready = vec![first];
                while let Ok(more) = replies.try_recv() {
                    ready.push(more);
                }
                order(&mut lanes, ready, (&mut buffer, &mut written));
            }
        }
        if !buffer.is_empty() {
            if !matches!(
                timeout(send_timeout, writer.write_all(&buffer)).await,
                Ok(Ok(()))
            ) {
                outbound.close();
                return;
            }
            buffer.clear();
        }
        // The replies left: their requests' permits go back to the reader,
        // their bytes to the outbound limits.
        written.clear();
    }
}
