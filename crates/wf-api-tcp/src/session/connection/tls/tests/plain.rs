//! Plain-TCP single-task duplex (`run_stream` / `run_plain`) tests: vectored
//! multi-frame bursts, `NO_REPLY` permit release, and half-close reply drain.

use std::time::Duration;

use tokio::io::{AsyncWriteExt, duplex};

use crate::frame::{FLAG_NO_REPLY, Opcode};

use super::super::super::super::{Connections, InFlight};
use super::super::run_stream;
use super::{TestResult, make_context, ping_frame, read_reply};

fn no_reply_ping_frame(id: u64) -> Vec<u8> {
    let mut frame = Vec::with_capacity(24);
    frame.extend_from_slice(b"FSNP\x01");
    frame.push(FLAG_NO_REPLY);
    frame.extend_from_slice(&0_u32.to_be_bytes());
    frame.extend_from_slice(&Opcode::Ping.code().to_be_bytes());
    frame.extend_from_slice(&id.to_be_bytes());
    frame.extend_from_slice(&0_u32.to_be_bytes());
    frame
}

#[test]
fn plain_duplex_vectored_burst_and_half_close_drain() -> TestResult {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    rt.block_on(async {
        let (mut client, server_io) = duplex(8 * 1024);
        let server = tokio::spawn(run_stream(
            server_io,
            make_context(InFlight::default(), Connections::default()),
            None,
        ));
        let mut burst = Vec::new();
        for id in 1_u64..=12 {
            burst.extend_from_slice(&ping_frame(id, format!("payload-{id}").as_bytes())?);
        }
        client.write_all(&burst).await?;
        client.shutdown().await?;
        for expected in 1_u64..=12 {
            let (id, _) = tokio::time::timeout(Duration::from_secs(2), read_reply(&mut client))
                .await
                .map_err(|_| "plain duplex vectored reply timed out")??;
            assert_eq!(id, expected);
        }
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .map_err(|_| "plain duplex did not exit after half-close drain")??;
        Ok(())
    })
}

#[test]
fn plain_duplex_releases_no_reply_permits_and_tracks_is_closing() -> TestResult {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    rt.block_on(async {
        let in_flight = InFlight {
            requests: 2,
            ..InFlight::default()
        };
        let (mut client, server_io) = duplex(16 * 1024);
        let server = tokio::spawn(run_stream(
            server_io,
            make_context(in_flight, Connections::default()),
            None,
        ));
        for id in 1_u64..=8 {
            client.write_all(&no_reply_ping_frame(id)).await?;
        }
        client
            .write_all(&ping_frame(99, b"after-no-reply")?)
            .await?;
        let (id, _) = tokio::time::timeout(Duration::from_secs(2), read_reply(&mut client))
            .await
            .map_err(|_| "plain duplex stalled on NO_REPLY permits")??;
        assert_eq!(id, 99);
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .map_err(|_| "plain duplex did not exit")??;
        Ok(())
    })
}
