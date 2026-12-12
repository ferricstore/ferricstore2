//! Requests that want no reply still give back their in-flight permits.

use std::time::Duration;

use tokio::io::AsyncWriteExt;

use crate::frame::FLAG_NO_REPLY;

use super::super::super::super::{Connections, InFlight};
use super::{TestResult, connect_duplex, ping_frame, read_reply};

/// A ping that wants no reply: the same frame with `FLAG_NO_REPLY` set.
fn quiet_ping(id: u64) -> TestResult<Vec<u8>> {
    let mut frame = ping_frame(id, b"quiet")?;
    let flags = frame.get_mut(5).ok_or("short header")?;
    *flags |= FLAG_NO_REPLY;
    Ok(frame)
}

#[test]
fn no_reply_requests_free_their_permits_without_a_later_reply() -> TestResult {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    rt.block_on(async {
        let in_flight = InFlight {
            requests: 2,
            ..InFlight::default()
        };
        let (mut client, server) =
            connect_duplex(16 * 1024, in_flight, Connections::default()).await?;
        // More quiet requests than the connection may hold in flight: each
        // one's empty reply must free its permit, or the reader stops.
        let mut frames = Vec::new();
        for id in 1..=5 {
            frames.extend_from_slice(&quiet_ping(id)?);
        }
        frames.extend_from_slice(&ping_frame(99, b"loud")?);
        client.write_all(&frames).await?;
        client.flush().await?;
        let (id, _) = tokio::time::timeout(Duration::from_secs(2), read_reply(&mut client))
            .await
            .map_err(|_| "quiet requests kept their permits: the connection stalled")??;
        assert_eq!(id, 99);
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .map_err(|_| "run_tls did not exit")??;
        Ok(())
    })
}
