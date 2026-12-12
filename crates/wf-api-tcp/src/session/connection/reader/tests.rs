use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tokio::io::{AsyncWriteExt, duplex};
use tokio::sync::watch;

use super::super::super::budget::{ConnBudget, Node};
use super::super::super::{Connections, InFlight};
use super::{ACTIVE_READ_BUF_BYTES, BodyRef, FrameReader, IDLE_READ_BUF_BYTES, MAX_READ_BUF_BYTES};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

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

async fn read_one_frame<R: tokio::io::AsyncRead + Unpin>(
    frames: &mut FrameReader<R>,
    budget: &ConnBudget,
    idle: Duration,
) -> TestResult<(u64, Vec<u8>, bool)> {
    let mut closed = Box::pin(std::future::pending::<()>());
    let header = frames
        .read_header(
            (idle, Duration::from_secs(5)),
            (budget, false),
            (&mut || true, &mut || {}),
            &mut closed,
        )
        .await
        .ok_or("unexpected EOF reading header")?;
    let len = usize::try_from(header.body_len)?;
    let body_ref = frames
        .read_body(len, Duration::from_secs(5))
        .await
        .ok_or("unexpected EOF reading body")?;
    let is_scratch = matches!(body_ref, BodyRef::Scratch { .. });
    let payload = frames.body_slice(&body_ref).to_vec();
    frames.release_body(body_ref);
    Ok((header.request_id, payload, is_scratch))
}

#[test]
fn frame_reader_starts_at_512b_grows_through_4k_to_64k_and_shrinks_when_idle() -> TestResult {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        // A paused clock: on a stalled runner the next frame and the idle
        // shrink fall due together, and the reader rightly reads first.
        .start_paused(true)
        .build()?;
    runtime.block_on(async {
        let (mut client, server) = duplex(256 * 1024);
        let budget = make_budget();
        let mut frames = FrameReader::new(server, None);
        assert_eq!(IDLE_READ_BUF_BYTES, 512);
        assert_eq!(frames.state.buf.len(), IDLE_READ_BUF_BYTES);
        assert_eq!(frames.state.buf.capacity(), IDLE_READ_BUF_BYTES);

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

        // Parking idle past IDLE_SHRINK_DELAY releases the grown buffer back to 512 B.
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
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        // A paused clock: on a stalled runner the next frame and the idle
        // shrink fall due together, and the reader rightly reads first.
        .start_paused(true)
        .build()?;
    runtime.block_on(async {
        let (mut client, server) = duplex(256 * 1024);
        let budget = make_budget();
        let mut frames = FrameReader::new(server, None);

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
fn auth_watch_closes_idle_reader_immediately_without_1s_polling() -> TestResult {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    runtime.block_on(async {
        let (_client, server) = duplex(4096);
        let budget = make_budget();
        let (tx, rx) = watch::channel(0_u64);
        let mut frames = FrameReader::new(server, Some(rx));
        let holds = Arc::new(AtomicBool::new(true));
        let revoke = Arc::clone(&holds);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            revoke.store(false, Ordering::Release);
            tx.send_replace(1);
        });
        let started = Instant::now();
        let mut closed = Box::pin(std::future::pending::<()>());
        let header = frames
            .read_header(
                (Duration::from_secs(60), Duration::from_secs(5)),
                (&budget, false),
                (&mut || holds.load(Ordering::Acquire), &mut || {}),
                &mut closed,
            )
            .await;
        let elapsed = started.elapsed();
        assert!(header.is_none());
        assert!(
            elapsed < Duration::from_millis(400),
            "expected immediate watch wake, took {elapsed:?}"
        );
        Ok(())
    })
}

#[test]
fn auth_watch_spares_valid_session_and_honors_idle_and_active_subscriptions() -> TestResult {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    runtime.block_on(async {
        // Unrelated auth change while valid does not close; idle timeout still fires.
        let (_client, server) = duplex(4096);
        let budget = make_budget();
        let (tx, rx) = watch::channel(0_u64);
        let mut frames = FrameReader::new(server, Some(rx));
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            tx.send_replace(1);
        });
        let started = Instant::now();
        let mut closed = Box::pin(std::future::pending::<()>());
        let header = frames
            .read_header(
                (Duration::from_millis(90), Duration::from_secs(5)),
                (&budget, false),
                (&mut || true, &mut || {}),
                &mut closed,
            )
            .await;
        assert!(header.is_none());
        assert!(started.elapsed() >= Duration::from_millis(75));

        // Active subscription spares idle timeout until revoked via auth watch.
        let (_client2, server2) = duplex(4096);
        let active_budget = make_budget();
        active_budget.add_subscription();
        let (tx2, rx2) = watch::channel(0_u64);
        let mut frames2 = FrameReader::new(server2, Some(rx2));
        let holds = Arc::new(AtomicBool::new(true));
        let revoke = Arc::clone(&holds);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            revoke.store(false, Ordering::Release);
            tx2.send_replace(1);
        });
        let started = Instant::now();
        let mut closed2 = Box::pin(std::future::pending::<()>());
        let header = frames2
            .read_header(
                (Duration::from_millis(40), Duration::from_secs(5)),
                (&active_budget, false),
                (&mut || holds.load(Ordering::Acquire), &mut || {}),
                &mut closed2,
            )
            .await;
        assert!(header.is_none());
        assert!(started.elapsed() >= Duration::from_millis(100));
        active_budget.remove_subscription();
        Ok(())
    })
}

#[test]
fn active_depth1_frames_keep_budget_reserves_and_buffer_warm_until_quiet() -> TestResult {
    // A paused clock moves only while every task waits, so a stalled test
    // thread cannot fire the shrink timer and the writer's quiet sleep
    // together, letting the next frame land before the shrink.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()?;
    runtime.block_on(async {
        let (mut client, server) = duplex(64 * 1024);
        let budget = make_budget();
        let (_tx, rx) = watch::channel(0_u64);
        let mut frames = FrameReader::new(server, Some(rx));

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
            // Stay quiet past IDLE_SHRINK_DELAY so reserves and buffer shrink.
            tokio::time::sleep(Duration::from_millis(25)).await;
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

        // Quiet period past IDLE_SHRINK_DELAY flushes reserves and shrinks buffer.
        let (id3, _, _) = read_one_frame(&mut frames, &budget, Duration::from_secs(5)).await?;
        let _client = writer.await??;
        assert_eq!(id3, 3);
        assert!(!budget.has_local_reserves());
        assert_eq!(frames.state.buf.len(), IDLE_READ_BUF_BYTES);
        Ok(())
    })
}
