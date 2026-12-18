use std::io::ErrorKind;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::Instant;

use super::Stall;

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// Runs `work` on a paused clock: time moves only when every task waits,
/// and then straight to the next timer, so no wait here depends on how
/// busy the machine is.
fn run(work: impl Future<Output = TestResult>) -> TestResult {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()?
        .block_on(work)
}

const LIMIT: Duration = Duration::from_millis(60);

#[test]
fn a_write_the_client_never_reads_fails_once_it_waited_the_limit() -> TestResult {
    run(async {
        // A pipe that holds 16 bytes, whose far end reads nothing.
        let (near, _far) = tokio::io::duplex(16);
        let mut stream = Stall::new(near, LIMIT);
        let started = Instant::now();
        let Err(error) = stream.write_all(&[7; 64]).await else {
            return Err("the write went through".into());
        };
        assert_eq!(error.kind(), ErrorKind::TimedOut);
        assert!(started.elapsed() >= LIMIT, "{:?}", started.elapsed());
        Ok(())
    })
}

#[test]
fn a_write_the_client_reads_slowly_goes_through() -> TestResult {
    run(async {
        let (near, mut far) = tokio::io::duplex(16);
        let mut stream = Stall::new(near, LIMIT);
        // The far end takes 16 bytes every third of the limit: each wait
        // is short, though the whole write takes longer than the limit.
        let reader = tokio::spawn(async move {
            let mut read: Vec<u8> = Vec::new();
            let mut chunk = [0_u8; 16];
            while read.len() < 96 {
                tokio::time::sleep(LIMIT / 3).await;
                let count = far.read(&mut chunk).await.unwrap_or(0);
                read.extend(chunk.iter().take(count));
            }
            read
        });
        let started = Instant::now();
        stream.write_all(&[7; 96]).await?;
        stream.flush().await?;
        assert_eq!(reader.await?, vec![7_u8; 96]);
        assert!(started.elapsed() > LIMIT, "{:?}", started.elapsed());
        Ok(())
    })
}

#[test]
fn reads_wait_as_long_as_they_need() -> TestResult {
    run(async {
        let (near, mut far) = tokio::io::duplex(16);
        let mut stream = Stall::new(near, LIMIT);
        let writer = tokio::spawn(async move {
            tokio::time::sleep(LIMIT * 2).await;
            far.write_all(b"late").await
        });
        let mut read = [0_u8; 4];
        stream.read_exact(&mut read).await?;
        assert_eq!(&read, b"late");
        writer.await??;
        Ok(())
    })
}
