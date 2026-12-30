use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWriteExt, duplex};
use tokio::sync::watch;

use crate::frame::{HEADER_LEN, Header};

use super::super::super::budget::{ConnBudget, Node};
use super::super::super::watchers::{Watchers, Watching};
use super::super::super::{Connections, InFlight};
use super::idle::BUSY_TIMER_DELAYS;
use super::{
    ACTIVE_READ_BUF_BYTES, BodyRef, FillNow, FrameBuf, IDLE_READ_BUF_BYTES, MAX_READ_BUF_BYTES,
    Spare,
};

mod quiet;
mod timer;
mod users;

use users::{lasting, login};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn rt(paused: bool) -> TestResult<tokio::runtime::Runtime> {
    let mut b = tokio::runtime::Builder::new_current_thread();
    b.enable_time();
    if paused {
        b.start_paused(true);
    }
    Ok(b.build()?)
}

fn make_budget() -> Arc<ConnBudget> {
    let guards = Connections::default();
    let node = Node::new(&guards);
    ConnBudget::new(InFlight::default(), guards, node)
}

fn encode_request_frame(request_id: u64, body: &[u8]) -> TestResult<Vec<u8>> {
    let mut frame = Vec::with_capacity(24_usize.saturating_add(body.len()));
    frame.extend_from_slice(b"FSNP");
    frame.extend_from_slice(&[0x01, 0]);
    frame.extend_from_slice(&0_u32.to_be_bytes());
    frame.extend_from_slice(&0x0003_u16.to_be_bytes());
    frame.extend_from_slice(&request_id.to_be_bytes());
    frame.extend_from_slice(&u32::try_from(body.len())?.to_be_bytes());
    frame.extend_from_slice(body);
    Ok(frame)
}

struct BufDriver<R> {
    reader: R,
    state: FrameBuf,
    /// The task's place among its server's watchers, as a connection has.
    watching: Watching,
}

impl<R: AsyncRead + Unpin> BufDriver<R> {
    fn new(reader: R, auth_watch: Option<watch::Receiver<u64>>) -> Self {
        Self::watched(reader, auth_watch, &Arc::default())
    }

    /// A reader whose task `watchers` wakes when the users change.
    fn watched(
        reader: R,
        auth_watch: Option<watch::Receiver<u64>>,
        watchers: &Arc<Watchers>,
    ) -> Self {
        Self {
            reader,
            state: FrameBuf::new(auth_watch),
            watching: Watching::new(Arc::clone(watchers)),
        }
    }

    async fn read_header(
        &mut self,
        idle: Duration,
        budget: &ConnBudget,
        holds: &mut impl FnMut() -> bool,
    ) -> Option<Header> {
        if self.state.available() == 0 {
            let (idle_wait, shrink_wait) = FrameBuf::idle_waits(idle);
            let mut last = self.state.last_activity();
            let mut noop = || {};
            let read = std::future::poll_fn(|cx| {
                self.watching.keep(cx.waker());
                self.state.poll_idle_read(
                    &mut self.reader,
                    &mut lasting((idle_wait, shrink_wait), budget, Spare::None),
                    (&mut last, &mut || login(holds()), &mut noop),
                    cx,
                )
            })
            .await?;
            self.state.record_read(read);
            if read == 0 {
                return None;
            }
        }
        if self.state.available() < HEADER_LEN {
            self.state.prepare_buffered(HEADER_LEN);
            if !self.fill_buffered(HEADER_LEN).await {
                return None;
            }
        }
        self.state.take_header_buffered()
    }

    async fn fill_buffered(&mut self, needed: usize) -> bool {
        std::future::poll_fn(
            |cx| match self.state.poll_fill_now(&mut self.reader, cx, needed) {
                FillNow::Done => Poll::Ready(true),
                FillNow::Eof => Poll::Ready(false),
                FillNow::Pending => Poll::Pending,
            },
        )
        .await
    }

    async fn read_body(&mut self, length: usize) -> Option<BodyRef> {
        if length == 0 {
            return Some(self.state.take_buffered_body(0));
        }
        if length <= MAX_READ_BUF_BYTES {
            self.state.prepare_buffered(length);
            return self
                .fill_buffered(length)
                .await
                .then(|| self.state.take_buffered_body(length));
        }
        self.state.prime_scratch(length);
        let ok = std::future::poll_fn(|cx| {
            match self.state.poll_fill_scratch(&mut self.reader, cx, length) {
                FillNow::Done => Poll::Ready(true),
                FillNow::Eof => Poll::Ready(false),
                FillNow::Pending => Poll::Pending,
            }
        })
        .await;
        ok.then_some(BodyRef::Scratch { len: length })
    }
}

async fn read_one_frame<R: AsyncRead + Unpin>(
    frames: &mut BufDriver<R>,
    budget: &ConnBudget,
    idle: Duration,
) -> TestResult<(u64, Vec<u8>, bool)> {
    let header = frames
        .read_header(idle, budget, &mut || true)
        .await
        .ok_or("unexpected EOF reading header")?;
    let len = usize::try_from(header.body_len)?;
    let body_ref = frames
        .read_body(len)
        .await
        .ok_or("unexpected EOF reading body")?;
    let is_scratch = matches!(body_ref, BodyRef::Scratch { .. });
    let payload = frames.state.body_slice(&body_ref).to_vec();
    frames.state.release_body(body_ref);
    Ok((header.request_id, payload, is_scratch))
}

/// A connection that waits for its next request holds no read buffer
/// (ADR-039): none before its first byte, and none again once it has been
/// quiet for the shrink delay.
#[test]
fn a_reader_waiting_for_a_request_holds_no_buffer() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(4096);
        let budget = make_budget();
        let mut frames = BufDriver::new(server, None);
        assert_eq!(frames.state.buf.capacity(), 0, "set aside before a byte");

        client
            .write_all(&encode_request_frame(1, b"first")?)
            .await?;
        let (id, body, _) = read_one_frame(&mut frames, &budget, Duration::from_secs(5)).await?;
        assert_eq!((id, body.as_slice()), (1, &b"first"[..]));
        assert_eq!(frames.state.buf.len(), IDLE_READ_BUF_BYTES);

        // Quiet past the shrink delay, it gives the buffer back.
        let waited = tokio::time::timeout(
            Duration::from_millis(50),
            frames.read_header(Duration::from_secs(60), &budget, &mut || true),
        )
        .await;
        assert!(waited.is_err(), "nothing was sent");
        assert_eq!(frames.state.buf.capacity(), 0, "kept while idle");

        // The next request is read as any other.
        client
            .write_all(&encode_request_frame(2, b"second")?)
            .await?;
        let (id, body, _) = read_one_frame(&mut frames, &budget, Duration::from_secs(5)).await?;
        assert_eq!((id, body.as_slice()), (2, &b"second"[..]));
        Ok(())
    })
}

/// A first read that brings more than the header is kept whole.
#[test]
fn a_reader_keeps_every_byte_its_first_read_brought() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(64 * 1024);
        let budget = make_budget();
        let mut frames = BufDriver::new(server, None);
        // Three requests in one write: more than the 512 bytes a first
        // read takes, so the rest follows through the grown buffer.
        let bodies = [vec![b'a'; 300], vec![b'b'; 300], vec![b'c'; 300]];
        let mut burst = Vec::new();
        for (id, body) in (1_u64..).zip(&bodies) {
            burst.extend_from_slice(&encode_request_frame(id, body)?);
        }
        client.write_all(&burst).await?;
        for (id, body) in (1_u64..).zip(&bodies) {
            let (got_id, got_body, _) =
                read_one_frame(&mut frames, &budget, Duration::from_secs(5)).await?;
            assert_eq!(got_id, id);
            assert_eq!(&got_body, body);
        }
        Ok(())
    })
}

#[test]
fn frame_reader_grows_from_512b_through_4k_to_64k_and_shrinks_when_idle() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(256 * 1024);
        let budget = make_budget();
        let mut frames = BufDriver::new(server, None);
        assert_eq!(IDLE_READ_BUF_BYTES, 512);
        assert_eq!(frames.state.buf.capacity(), 0);

        // A small compact frame (e.g. PUSH.CREDIT / PING) stays at 512 B with zero realloc.
        let small = vec![b'c'; 32];
        client.write_all(&encode_request_frame(1, &small)?).await?;
        let (got_id, got_body, is_scratch) =
            read_one_frame(&mut frames, &budget, Duration::from_secs(5)).await?;
        assert_eq!(got_id, 1);
        assert_eq!(got_body, small);
        assert!(!is_scratch);
        assert_eq!(frames.state.buf.len(), IDLE_READ_BUF_BYTES);
        assert_eq!(frames.state.buf.capacity(), IDLE_READ_BUF_BYTES);

        // Filling the 512 B buffer steps straight up to 4 KiB.
        let step_body = vec![b's'; 600];
        client
            .write_all(&encode_request_frame(2, &step_body)?)
            .await?;
        let (got_id, got_body, is_scratch) =
            read_one_frame(&mut frames, &budget, Duration::from_secs(5)).await?;
        assert_eq!(got_id, 2);
        assert_eq!(got_body, step_body);
        assert!(!is_scratch);
        assert_eq!(frames.state.buf.len(), ACTIVE_READ_BUF_BYTES);

        // Pipelined burst (> 64 KiB) grows smoothly from 4 KiB up to 64 KiB.
        let payload = vec![b'p'; 512];
        let mut burst = Vec::new();
        for id in 3_u64..=202 {
            burst.extend_from_slice(&encode_request_frame(id, &payload)?);
        }
        client.write_all(&burst).await?;

        let mut max_seen = frames.state.buf.len();
        for id in 3_u64..=202 {
            let (got_id, got_body, is_scratch) =
                read_one_frame(&mut frames, &budget, Duration::from_secs(5)).await?;
            assert_eq!(got_id, id);
            assert_eq!(got_body, payload);
            assert!(!is_scratch);
            max_seen = max_seen.max(frames.state.buf.len());
        }
        assert_eq!(max_seen, MAX_READ_BUF_BYTES);
        assert_eq!(frames.state.buf.len(), MAX_READ_BUF_BYTES);

        // Parking idle past IDLE_SHRINK_DELAY releases the grown buffer; the
        // next request starts from 512 B again.
        let trailing = encode_request_frame(203, b"small")?;
        let writer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            client.write_all(&trailing).await?;
            Ok::<_, std::io::Error>(client)
        });
        let (got_id, got_body, _) =
            read_one_frame(&mut frames, &budget, Duration::from_secs(5)).await?;
        let _client = writer.await??;
        assert_eq!(got_id, 203);
        assert_eq!(got_body, b"small");
        assert_eq!(frames.state.buf.len(), IDLE_READ_BUF_BYTES);
        assert_eq!(frames.state.buf.capacity(), IDLE_READ_BUF_BYTES);
        Ok(())
    })
}

#[test]
fn frame_reader_grows_for_medium_body_and_uses_scratch_for_large_body() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(256 * 1024);
        let budget = make_budget();
        let mut frames = BufDriver::new(server, None);

        // Medium frame (20 KiB: > 512 B and <= 64 KiB) grows buf to 32 KiB without scratch.
        let medium = vec![0xAB_u8; 20 * 1024];
        client.write_all(&encode_request_frame(1, &medium)?).await?;
        let (id, body, is_scratch) =
            read_one_frame(&mut frames, &budget, Duration::from_secs(5)).await?;
        assert_eq!(id, 1);
        assert_eq!(body, medium);
        assert!(!is_scratch);
        assert_eq!(frames.state.buf.len(), 32 * 1024);

        // Large frame (100 KiB: > 64 KiB) uses scratch and releases it when idle.
        let large = vec![0xCD_u8; 100 * 1024];
        let large_frame = encode_request_frame(2, &large)?;
        let trailing = encode_request_frame(3, b"ok")?;
        let writer = tokio::spawn(async move {
            client.write_all(&large_frame).await?;
            tokio::time::sleep(Duration::from_millis(25)).await;
            client.write_all(&trailing).await?;
            Ok::<_, std::io::Error>(client)
        });
        let (id, body, is_scratch) =
            read_one_frame(&mut frames, &budget, Duration::from_secs(5)).await?;
        assert_eq!(id, 2);
        assert_eq!(body, large);
        assert!(is_scratch);
        assert!(frames.state.scratch.capacity() >= 100 * 1024);

        let (id, body, _) = read_one_frame(&mut frames, &budget, Duration::from_secs(5)).await?;
        let _client = writer.await??;
        assert_eq!(id, 3);
        assert_eq!(body, b"ok");
        assert_eq!(frames.state.buf.len(), IDLE_READ_BUF_BYTES);
        assert_eq!(frames.state.buf.capacity(), IDLE_READ_BUF_BYTES);
        assert_eq!(frames.state.scratch.capacity(), 0);
        Ok(())
    })
}

#[test]
fn active_depth1_frames_keep_budget_reserves_and_buffer_warm_until_quiet() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(64 * 1024);
        let budget = make_budget();
        let (_tx, rx) = watch::channel(0_u64);
        let mut frames = BufDriver::new(server, Some(rx));
        quiet::busy(&mut client, &mut frames, &budget).await?;
        // A busy connection's timer fires a period after it was set.
        let (_, delay) = FrameBuf::idle_waits(Duration::from_secs(5));
        let period = delay.saturating_mul(BUSY_TIMER_DELAYS);

        // First frame grows buffer to 4 KiB and populates local budget reserves.
        let body = vec![b'a'; 600];
        let f1 = encode_request_frame(1, &body)?;
        let f2 = encode_request_frame(2, &body)?;
        let f3 = encode_request_frame(3, b"tail")?;
        let writer = tokio::spawn(async move {
            client.write_all(&f1).await?;
            // Yield briefly (< 5ms IDLE_SHRINK_DELAY) so reader parks once active.
            tokio::task::yield_now().await;
            client.write_all(&f2).await?;
            // Stay quiet past the timer's period so reserves and buffer shrink.
            tokio::time::sleep(period.saturating_mul(2)).await;
            client.write_all(&f3).await?;
            Ok::<_, std::io::Error>(client)
        });

        let (id1, _, _) = read_one_frame(&mut frames, &budget, Duration::from_secs(5)).await?;
        assert_eq!(id1, 1);
        let permits = budget.try_admit(600).ok_or("admit failed")?;
        drop(permits);
        assert!(budget.has_local_reserves());
        assert_eq!(frames.state.buf.len(), ACTIVE_READ_BUF_BYTES);

        // Active depth-1 arrival keeps buffer and local reserves warm!
        let (id2, _, _) = read_one_frame(&mut frames, &budget, Duration::from_secs(5)).await?;
        assert_eq!(id2, 2);
        assert!(budget.has_local_reserves());
        assert_eq!(frames.state.buf.len(), ACTIVE_READ_BUF_BYTES);

        // Quiet past the timer's period flushes reserves and shrinks buffer.
        let (id3, _, _) = read_one_frame(&mut frames, &budget, Duration::from_secs(5)).await?;
        let _client = writer.await??;
        assert_eq!(id3, 3);
        assert!(!budget.has_local_reserves());
        assert_eq!(frames.state.buf.len(), IDLE_READ_BUF_BYTES);
        Ok(())
    })
}
