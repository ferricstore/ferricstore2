//! Outbound framing helpers for the duplex connection driver: lane ordering,
//! vectored write cursor advancement, idle buffer shrinking, and permit release.

use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use tokio::io::AsyncWrite;

use super::super::budget::{ConnBudget, Held};

mod lanes;

pub(super) use lanes::{Lanes, push_ordered};

/// Maximum `IoSlice` entries passed to one `write_vectored` call.
const MAX_IOVECS: usize = 64;
/// Capacity above which `coalesce` is released before parking idle.
const MAX_IDLE_COALESCE_CAP: usize = 4096;
/// Capacity above which `frames` and `written` are released before parking idle.
const MAX_IDLE_BATCH_CAP: usize = 32;

pub(super) type Told = Pin<Box<dyn std::future::Future<Output = Duration> + Send>>;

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
