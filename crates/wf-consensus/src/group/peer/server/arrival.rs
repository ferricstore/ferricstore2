//! How a request arrives at the peer server: the wait for its frame, and
//! what the frame holds.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};

use super::super::super::wire::{self, Recipient, Request};
use super::super::frame;

/// How long a request may take to arrive once its first byte did.
const READ_TIMEOUT: Duration = Duration::from_secs(60);

/// What `future` gives within `limit`; `None` when it fails or takes longer.
pub(super) async fn timed<T>(
    limit: Duration,
    future: impl Future<Output = std::io::Result<T>>,
) -> Option<T> {
    tokio::time::timeout(limit, future).await.ok()?.ok()
}

/// Reads the next request into `body`; `None` once the connection ended or
/// a request that began did not arrive in time.
///
/// The wait for a request to begin has no limit: a leader asks for a
/// snapshot over one kept connection every so many entries, minutes apart
/// in a quiet group, and one closed meanwhile looks to it like a follower
/// that started again, whose parts it may no longer name, so it would
/// fetch the whole machine each time (ADR-023).
pub(super) async fn next_request<S: AsyncRead + Unpin>(
    stream: &mut BufReader<S>,
    limit: u32,
    body: &mut Vec<u8>,
) -> Option<()> {
    if stream.fill_buf().await.ok()?.is_empty() {
        return None;
    }
    timed(READ_TIMEOUT, frame::read_frame_into(stream, limit, body)).await
}

/// The request a frame's `body` holds and whom it is for; an append with
/// entries takes the body, which its entries then share.
pub(super) fn decode_body(body: &mut Vec<u8>) -> std::io::Result<(Recipient, Request)> {
    if wire::is_nonempty_append(body) {
        let mut owned = std::mem::take(body);
        if owned.capacity() > owned.len().saturating_add(4_096) {
            owned.shrink_to_fit();
        }
        wire::decode_request_owned(&Arc::new(owned))
    } else {
        wire::decode_request(body)
    }
}
