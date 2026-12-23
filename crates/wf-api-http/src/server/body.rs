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

/// Cap on initial body buffer pre-allocation from an untrusted `Content-Length`
/// header so a client cannot force a multi-megabyte allocation before sending
/// bytes.
const INITIAL_CAPACITY_CAP: usize = 64 * 1024;

fn initial_capacity(declared: u64) -> usize {
    usize::try_from(declared)
        .unwrap_or(0)
        .min(INITIAL_CAPACITY_CAP)
}

async fn read_body<B>(mut body: B, max: usize, deadline: Instant) -> Result<Vec<u8>, Unread>
where
    B: Body<Data = Bytes> + Unpin,
{
    let limit = u64::try_from(max).unwrap_or(u64::MAX);
    let declared = body.size_hint().lower();
    if declared > limit {
        return Err(Unread::TooLarge);
    }
    let mut bytes = Vec::with_capacity(initial_capacity(declared));
    loop {
        let next = std::future::poll_fn(|context| Pin::new(&mut body).poll_frame(context));
        let frame = match tokio::time::timeout_at(deadline, next).await {
            Err(_) => return Err(Unread::Late),
            Ok(None) => return Ok(bytes),
            Ok(Some(Err(_))) => return Err(Unread::Broken),
            Ok(Some(Ok(frame))) => frame,
        };
        // Trailers are not part of the body.
        let Ok(data) = frame.into_data() else {
            continue;
        };
        if bytes.len().saturating_add(data.len()) > max {
            return Err(Unread::TooLarge);
        }
        bytes.extend_from_slice(&data);
    }
}

/// Reads `body` whole: at most `max` bytes, arriving by `deadline`. A body
/// whose declared length is past the limit is refused before any of it is
/// read.
pub(super) async fn read(body: Incoming, max: usize, deadline: Instant) -> Result<Vec<u8>, Unread> {
    read_body(body, max, deadline).await
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use std::time::Duration;

    use hyper::body::{Body, Bytes, Frame, SizeHint};
    use tokio::time::Instant;

    use super::{INITIAL_CAPACITY_CAP, Unread, initial_capacity, read_body};

    struct FakeBody {
        declared: u64,
        chunks: Vec<Bytes>,
    }

    impl Body for FakeBody {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _context: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
            if self.chunks.is_empty() {
                Poll::Ready(None)
            } else {
                let next = self.chunks.remove(0);
                Poll::Ready(Some(Ok(Frame::data(next))))
            }
        }

        fn size_hint(&self) -> SizeHint {
            SizeHint::with_exact(self.declared)
        }
    }

    #[test]
    fn content_length_preallocation_is_capped() -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(initial_capacity(0), 0);
        assert_eq!(initial_capacity(1_024), 1_024);
        assert_eq!(initial_capacity(64 * 1024), INITIAL_CAPACITY_CAP);
        assert_eq!(initial_capacity(16 * 1024 * 1024), INITIAL_CAPACITY_CAP);

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()?;
        rt.block_on(async {
            let deadline = Instant::now() + Duration::from_secs(5);
            let body = FakeBody {
                declared: 16 * 1024 * 1024,
                chunks: vec![Bytes::from_static(b"hello")],
            };
            let got = read_body(body, 32 * 1024 * 1024, deadline).await;
            let Ok(bytes) = got else {
                return Err("expected body read to succeed".into());
            };
            assert_eq!(bytes, b"hello");
            assert!(
                bytes.capacity() <= INITIAL_CAPACITY_CAP,
                "allocated {} bytes for declared 16 MiB body",
                bytes.capacity()
            );

            let too_big = FakeBody {
                declared: 16 * 1024 * 1024,
                chunks: Vec::new(),
            };
            assert_eq!(
                read_body(too_big, 1024, deadline).await,
                Err(Unread::TooLarge)
            );
            Ok(())
        })
    }
}
