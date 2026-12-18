//! Bodies: an answer's, sent whole, and a request's, read whole within
//! the listener's limit and the request's time.

use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};

use hyper::body::{Body, Bytes, Frame, Incoming, SizeHint};
use tokio::time::Instant;

/// An answer's body: all of it at once, its length known.
pub(super) struct Full(Option<Bytes>);

impl Full {
    pub(super) fn new(bytes: Vec<u8>) -> Self {
        Self((!bytes.is_empty()).then(|| Bytes::from(bytes)))
    }
}

impl Body for Full {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        Poll::Ready(self.0.take().map(|bytes| Ok(Frame::data(bytes))))
    }

    fn is_end_stream(&self) -> bool {
        self.0.is_none()
    }

    fn size_hint(&self) -> SizeHint {
        let length = self.0.as_ref().map_or(0, Bytes::len);
        SizeHint::with_exact(u64::try_from(length).unwrap_or(u64::MAX))
    }
}

/// Why a request's body was not read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Unread {
    /// It is past the limit.
    TooLarge,
    /// It did not arrive in time.
    Late,
    /// The client stopped sending it.
    Broken,
}

/// Reads `body` whole: at most `max` bytes, arriving by `deadline`. A body
/// whose declared length is past the limit is refused before any of it is
/// read.
pub(super) async fn read(
    mut body: Incoming,
    max: usize,
    deadline: Instant,
) -> Result<Vec<u8>, Unread> {
    let limit = u64::try_from(max).unwrap_or(u64::MAX);
    let declared = body.size_hint().lower();
    if declared > limit {
        return Err(Unread::TooLarge);
    }
    let mut bytes = Vec::with_capacity(usize::try_from(declared).unwrap_or(0));
    loop {
        let next = std::future::poll_fn(|context| Pin::new(&mut body).poll_frame(context));
        let frame = match tokio::time::timeout_at(deadline, next).await {
            Err(_) => return Err(Unread::Late),
            Ok(None) => return Ok(bytes),
            Ok(Some(Err(_))) => return Err(Unread::Broken),
            Ok(Some(Ok(frame))) => frame,
        };
        // Trailers are not part of the body.
        if let Ok(data) = frame.into_data() {
            if bytes.len().saturating_add(data.len()) > max {
                return Err(Unread::TooLarge);
            }
            bytes.extend_from_slice(&data);
        }
    }
}
