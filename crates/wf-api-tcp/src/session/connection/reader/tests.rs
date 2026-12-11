use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tokio::io::{AsyncWriteExt, duplex};
use tokio::sync::watch;

use super::super::super::budget::{ConnBudget, Node};
use super::super::super::{Connections, InFlight};
use super::{BodyRef, FrameReader, INITIAL_READ_BUF_BYTES, MAX_READ_BUF_BYTES};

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
    auth_watch: Option<&mut watch::Receiver<u64>>,
) -> TestResult<(u64, Vec<u8>, bool)> {
    let mut closed = Box::pin(std::future::pending::<()>());
    let header = frames
        .read_header(
            (idle, Duration::from_secs(5)),
            budget,
            &mut || true,
            &mut closed,
            auth_watch,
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
fn frame_reader_starts_at_4k_grows_to_64k_and_shrinks_when_idle() -> TestResult {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    runtime.block_on(async {
        let (mut client, server) = duplex(256 * 1024);
        let budget = make_budget();
        let mut frames = FrameReader::new(server);
        assert_eq!(frames.buf.len(), INITIAL_READ_BUF_BYTES);
        assert_eq!(frames.buf.capacity(), INITIAL_READ_BUF_BYTES);

        // Pipelined burst (> 64 KiB) grows the buffer stepwise up to 64 KiB.
        let payload = vec![b'p'; 512];
        let mut burst = Vec::new();
        for id in 1_u64..=200 {
            burst.extend_from_slice(&encode_request_frame(id, &payload)?);
        }
        client.write_all(&burst).await?;

        let mut max_seen = frames.buf.len();
        for id in 1_u64..=200 {
            let (got_id, got_body, is_scratch) =
                read_one_frame(&mut frames, &budget, Duration::from_secs(5), None).await?;
            assert_eq!(got_id, id);
            assert_eq!(got_body, payload);
            assert!(!is_scratch);
            max_seen = max_seen.max(frames.buf.len());
        }
        assert_eq!(max_seen, MAX_READ_BUF_BYTES);
        assert_eq!(frames.buf.len(), MAX_READ_BUF_BYTES);

        // Parking idle releases the grown buffer back to 4 KiB before awaiting.
        let trailing = encode_request_frame(201, b"small")?;
        let writer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            client.write_all(&trailing).await?;
            Ok::<_, std::io::Error>(client)
        });
        let (got_id, got_body, _) =
            read_one_frame(&mut frames, &budget, Duration::from_secs(5), None).await?;
        let _client = writer.await??;
        assert_eq!(got_id, 201);
        assert_eq!(got_body, b"small");
        assert_eq!(frames.buf.len(), INITIAL_READ_BUF_BYTES);
        assert_eq!(frames.buf.capacity(), INITIAL_READ_BUF_BYTES);
        Ok(())
    })
}

#[test]
fn frame_reader_grows_for_medium_body_and_uses_scratch_for_large_body() -> TestResult {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    runtime.block_on(async {
        let (mut client, server) = duplex(256 * 1024);
        let budget = make_budget();
        let mut frames = FrameReader::new(server);

        // Medium frame (20 KiB: > 4 KiB and <= 64 KiB) grows buf to 32 KiB without scratch.
        let medium = vec![0xAB_u8; 20 * 1024];
        client.write_all(&encode_request_frame(1, &medium)?).await?;
        let (id, body, is_scratch) =
            read_one_frame(&mut frames, &budget, Duration::from_secs(5), None).await?;
        assert_eq!(id, 1);
        assert_eq!(body, medium);
        assert!(!is_scratch);
        assert_eq!(frames.buf.len(), 32 * 1024);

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
            read_one_frame(&mut frames, &budget, Duration::from_secs(5), None).await?;
        assert_eq!(id, 2);
        assert_eq!(body, large);
        assert!(is_scratch);
        assert!(frames.scratch.capacity() >= 100 * 1024);

        let (id, body, _) =
            read_one_frame(&mut frames, &budget, Duration::from_secs(5), None).await?;
        let _client = writer.await??;
        assert_eq!(id, 3);
        assert_eq!(body, b"ok");
        assert_eq!(frames.buf.len(), INITIAL_READ_BUF_BYTES);
        assert_eq!(frames.scratch.capacity(), 0);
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
        let mut frames = FrameReader::new(server);
        let (tx, mut rx) = watch::channel(0_u64);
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
                &budget,
                &mut || holds.load(Ordering::Acquire),
                &mut closed,
                Some(&mut rx),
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
        let mut frames = FrameReader::new(server);
        let (tx, mut rx) = watch::channel(0_u64);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            tx.send_replace(1);
        });
        let started = Instant::now();
        let mut closed = Box::pin(std::future::pending::<()>());
        let header = frames
            .read_header(
                (Duration::from_millis(90), Duration::from_secs(5)),
                &budget,
                &mut || true,
                &mut closed,
                Some(&mut rx),
            )
            .await;
        assert!(header.is_none());
        assert!(started.elapsed() >= Duration::from_millis(75));

        // Active subscription spares idle timeout until revoked via auth watch.
        let (_client2, server2) = duplex(4096);
        let active_budget = make_budget();
        active_budget.add_subscription();
        let mut frames2 = FrameReader::new(server2);
        let (tx2, mut rx2) = watch::channel(0_u64);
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
                &active_budget,
                &mut || holds.load(Ordering::Acquire),
                &mut closed2,
                Some(&mut rx2),
            )
            .await;
        assert!(header.is_none());
        assert!(started.elapsed() >= Duration::from_millis(100));
        active_budget.remove_subscription();
        Ok(())
    })
}
