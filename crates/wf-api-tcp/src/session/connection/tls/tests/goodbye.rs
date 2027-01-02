//! A connection the server ends says goodbye and reads on for a moment
//! (ADR-071), so that its client can read what it was told.

use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};
use tokio::time::Instant;

use super::super::super::super::{Connections, InFlight};
use super::super::run_stream;
use super::{TestResult, connect_duplex, make_context, ping_frame, read_reply};

/// What the pipe between the client and the server holds.
const PIPE: usize = 1024;

fn stopped_clock() -> TestResult<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()?)
}

/// How much `client` can still send, and how long it can.
async fn sends(client: &mut DuplexStream) -> (usize, Duration) {
    let (began, mut sent) = (Instant::now(), 0_usize);
    while client.write_all(&[b'?'; PIPE]).await.is_ok() {
        sent = sent.saturating_add(PIPE);
    }
    (sent, began.elapsed())
}

/// The end is told at once; the connection is kept for a second more.
#[test]
fn a_silent_client_is_told_at_once_and_left_after_a_second() -> TestResult {
    stopped_clock()?.block_on(async {
        let (mut client, server_io) = duplex(PIPE);
        let context = make_context(InFlight::default(), Connections::default());
        let server = tokio::spawn(run_stream(server_io, context, None));
        client.write_all(&ping_frame(1, b"last")?).await?;
        client.write_all(&[b'?'; 64]).await?;
        let began = Instant::now();
        assert_eq!(read_reply(&mut client).await?.0, 1);
        assert_eq!(client.read(&mut [0; 8]).await?, 0, "more than the answer");
        assert_eq!(began.elapsed(), Duration::ZERO, "told late");
        server.await?;
        assert_eq!(began.elapsed(), Duration::from_secs(1));
        Ok(())
    })
}

/// A client that hangs up in return is left at once.
#[test]
fn a_client_that_hangs_up_is_left_at_once() -> TestResult {
    stopped_clock()?.block_on(async {
        let (mut client, server_io) = duplex(PIPE);
        let context = make_context(InFlight::default(), Connections::default());
        let server = tokio::spawn(run_stream(server_io, context, None));
        let began = Instant::now();
        client.write_all(&[b'?'; 64]).await?;
        assert_eq!(client.read(&mut [0; 8]).await?, 0);
        drop(client);
        server.await?;
        assert_eq!(began.elapsed(), Duration::ZERO);
        Ok(())
    })
}

/// A client may have sent all it may have under way, and no more is read.
#[test]
fn what_a_client_goes_on_sending_is_read_up_to_its_limit() -> TestResult {
    stopped_clock()?.block_on(async {
        let (mut client, server_io) = duplex(PIPE);
        let in_flight = InFlight {
            bytes: 256 * 1024,
            ..InFlight::default()
        };
        let context = make_context(in_flight, Connections::default());
        let server = tokio::spawn(run_stream(server_io, context, None));
        let (sent, took) = sends(&mut client).await;
        assert!((256 * 1024..320 * 1024).contains(&sent), "it sent {sent}");
        assert_eq!(took, Duration::ZERO);
        server.await?;
        Ok(())
    })
}

/// Who was never let in may have sent a request or two.
#[test]
fn a_client_that_is_turned_away_sends_no_more_than_its_first_requests() -> TestResult {
    stopped_clock()?.block_on(async {
        let (mut client, server_io) = duplex(PIPE);
        let mut context = make_context(InFlight::default(), Connections::default());
        context.peer = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7));
        Arc::get_mut(&mut context.info)
            .ok_or("the context shares its server's settings")?
            .clients
            .protected_mode = true;
        let server = tokio::spawn(run_stream(server_io, context, None));
        let (sent, _) = sends(&mut client).await;
        assert!((64 * 1024..80 * 1024).contains(&sent), "it sent {sent}");
        server.await?;
        Ok(())
    })
}

/// A TLS client is told that the connection ended and was not cut off.
#[test]
fn a_tls_client_is_told_the_end() -> TestResult {
    stopped_clock()?.block_on(async {
        let (mut client, server) =
            connect_duplex(16 * 1024, InFlight::default(), Connections::default()).await?;
        client.write_all(&ping_frame(1, b"last")?).await?;
        client.write_all(&[b'?'; 64]).await?;
        client.flush().await?;
        assert_eq!(read_reply(&mut client).await?.0, 1);
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).await?;
        assert_eq!(rest.len(), 0, "more than the answer");
        drop(client);
        server.await?;
        Ok(())
    })
}
