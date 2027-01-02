//! A connection the server ends says goodbye and reads on for a moment
//! (ADR-071), so that its client can read what it was told.

use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Waker};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};
use tokio::time::Instant;
use wf_application::commands::flow::Term;

use super::super::super::super::dispatch::Context;
use super::super::super::super::stop::Stop;
use super::super::super::super::watchers::{Watchers, Watching};
use super::super::super::super::{Connections, InFlight};
use super::super::{DuplexConn, run_stream};
use super::{
    ReorderService, TestResult, connect_duplex, flow_get_frame, make_context, make_context_with,
    ping_frame, read_reply,
};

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

/// The context of a client that the server turns away: it comes from
/// another machine, and the server is in protected mode.
fn turned_away() -> TestResult<Context> {
    let mut context = make_context(InFlight::default(), Connections::default());
    context.peer = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7));
    Arc::get_mut(&mut context.info)
        .ok_or("the context shares its server's settings")?
        .clients
        .protected_mode = true;
    Ok(context)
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
        let server = tokio::spawn(run_stream(server_io, turned_away()?, None));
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

/// A TLS client that said it sends no more, while the last answer fills the
/// pipe, is still told the end: there is room for it once it reads.
#[test]
fn a_tls_client_that_is_done_sending_is_told_the_end_once_there_is_room() -> TestResult {
    const ROOM: usize = 4 * 1024;
    // A TLS record around an answer: its header, its type and its tag.
    const SEALED: usize = 5 + 1 + 16;
    stopped_clock()?.block_on(async {
        let (mut client, server) =
            connect_duplex(ROOM, InFlight::default(), Connections::default()).await?;
        client.write_all(&ping_frame(1, b"")?).await?;
        client.flush().await?;
        let around = read_reply(&mut client).await?.1.len().saturating_add(24);
        let fills = ROOM.saturating_sub(SEALED).saturating_sub(around);
        client
            .write_all(&ping_frame(2, &vec![b'z'; fills])?)
            .await?;
        client.shutdown().await?;
        // The server answers and reads the client's end meanwhile.
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        let began = Instant::now();
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).await?;
        assert_eq!(rest.len(), fills.saturating_add(around));
        server.await?;
        assert_eq!(began.elapsed(), Duration::ZERO, "told late");
        Ok(())
    })
}

/// A server that stops meanwhile has nothing more to tell a client that
/// was told the end: the client is still read on for its second.
#[test]
fn a_stop_cuts_no_goodbye_short() -> TestResult {
    stopped_clock()?.block_on(async {
        let (mut client, server_io) = duplex(PIPE);
        let (stop_now, stop) = Stop::on_call();
        let watchers = Arc::new(Watchers::default());
        let mut context = make_context(InFlight::default(), Connections::default());
        context.stop = stop;
        context.watching = Watching::new(Arc::clone(&watchers));
        let server = tokio::spawn(run_stream(server_io, context, None));
        client.write_all(&[b'?'; 64]).await?;
        assert_eq!(client.read(&mut [0; 8]).await?, 0);
        let began = Instant::now();
        stop_now(Duration::from_secs(5));
        watchers.wake();
        server.await?;
        assert_eq!(began.elapsed(), Duration::from_secs(1));
        Ok(())
    })
}

/// A client that is turned away as the server stops gets its one frame.
#[test]
fn a_client_that_is_turned_away_is_not_told_to_go() -> TestResult {
    stopped_clock()?.block_on(async {
        let mut told = Vec::new();
        for stops in [false, true] {
            let (mut client, server_io) = duplex(PIPE);
            let (stop_now, stop) = Stop::on_call();
            let mut context = turned_away()?;
            context.stop = stop;
            if stops {
                stop_now(Duration::from_secs(5));
            }
            let server = tokio::spawn(run_stream(server_io, context, None));
            let mut all = Vec::new();
            client.read_to_end(&mut all).await?;
            assert!(!all.is_empty(), "turned away without a word");
            told.push(all);
            drop(client);
            server.await?;
        }
        assert_eq!(told.first(), told.last());
        Ok(())
    })
}

/// What a connection held for its requests is given back before it waits
/// for its client to hang up.
#[test]
fn a_connection_that_says_goodbye_holds_nothing_of_its_requests() -> TestResult {
    const SENT: usize = 1024 * 1024;
    stopped_clock()?.block_on(async {
        let (mut client, server_io) = duplex(2 * SENT);
        let connections = Connections::default();
        let context = make_context(InFlight::default(), connections);
        let mut conn = DuplexConn::new(server_io, context, None);
        let drive = |conn: &mut DuplexConn<DuplexStream>| {
            conn.poll_step(&mut TaskContext::from_waker(Waker::noop()))
                .is_pending()
        };
        // A request, then half of a large one whose rest never comes.
        let mut large = ping_frame(2, &vec![b'z'; 2 * SENT])?;
        large.truncate(SENT);
        client.write_all(&ping_frame(1, b"first")?).await?;
        client.write_all(&large).await?;
        assert!(drive(&mut conn));
        assert_eq!(read_reply(&mut client).await?.0, 1);
        assert!(conn.frames.held_bytes() >= SENT);
        assert!(conn.budget.has_local_reserves(), "no reserve to give back");

        tokio::time::advance(connections.frame_timeout).await;
        assert!(drive(&mut conn), "left with no goodbye");
        assert_eq!(client.read(&mut [0; 8]).await?, 0);
        assert_eq!(conn.frames.held_bytes(), 0);
        assert_eq!(conn.out.held_bytes(), 0);
        assert!(!conn.budget.has_local_reserves());
        Ok(())
    })
}

/// Once no request is read any more, what was read of one is given back,
/// and not only when the last answer is there and sent.
#[test]
fn a_connection_that_waits_for_its_last_answer_holds_nothing_it_read() -> TestResult {
    const SENT: usize = 1024 * 1024;
    stopped_clock()?.block_on(async {
        let (mut client, server_io) = duplex(2 * SENT);
        let connections = Connections::default();
        let service = Arc::new(ReorderService {
            replies: Mutex::new(Vec::new()),
        });
        let context = make_context_with(service.clone(), InFlight::default(), connections);
        let mut conn = DuplexConn::new(server_io, context, None);
        let drive = |conn: &mut DuplexConn<DuplexStream>| {
            conn.poll_step(&mut TaskContext::from_waker(Waker::noop()))
                .is_pending()
        };
        let mut large = ping_frame(2, &vec![b'z'; 2 * SENT])?;
        large.truncate(SENT);
        client.write_all(&flow_get_frame(1, b"late")?).await?;
        client.write_all(&large).await?;
        assert!(drive(&mut conn));
        assert!(conn.frames.held_bytes() >= SENT);

        tokio::time::advance(connections.frame_timeout).await;
        assert!(drive(&mut conn), "ended before its last answer");
        assert_eq!(conn.frames.held_bytes(), 0);

        let reply = service.replies.lock().map_err(|_| "poisoned")?.pop();
        reply.ok_or("the request was not taken")?(Ok(Term::Nil));
        assert!(drive(&mut conn), "left with no goodbye");
        assert_eq!(read_reply(&mut client).await?.0, 1);
        assert_eq!(client.read(&mut [0; 8]).await?, 0);
        Ok(())
    })
}
