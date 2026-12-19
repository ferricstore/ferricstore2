//! What a connection holds of a request once it has read it (ADR-039).
//!
//! Nothing, and at once: a timer to give it back 15 ms later cost each
//! request that came after a quiet spell about 3 µs of the node's
//! processor time. Time stands still in these tests, so whatever is given
//! back here is given back with no timer.

use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Waker};

use tokio::io::{AsyncWriteExt, DuplexStream, duplex};
use wf_application::commands::flow::Term;

use super::super::super::super::{Connections, InFlight};
use super::super::DuplexConn;
use super::{
    ReorderService, TestResult, flow_get_frame, make_context, make_context_with, ping_frame,
    read_reply,
};

fn stopped_clock() -> TestResult<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()?)
}

/// Polls the connection until it waits: for a request, or for a reply to
/// write. Whether it goes on.
fn drive(conn: &mut DuplexConn<DuplexStream>) -> bool {
    conn.poll_step(&mut TaskContext::from_waker(Waker::noop()))
        .is_pending()
}

/// The bytes the connection's reader and writer hold.
fn held(conn: &DuplexConn<DuplexStream>) -> usize {
    conn.frames
        .held_bytes()
        .saturating_add(conn.out.held_bytes())
}

#[test]
fn a_connection_that_answered_a_request_holds_nothing_of_it() -> TestResult {
    stopped_clock()?.block_on(async {
        let (mut client, server_io) = duplex(8 * 1024);
        let context = make_context(InFlight::default(), Connections::default());
        let mut conn = DuplexConn::new(server_io, context, None);
        assert!(drive(&mut conn));
        assert_eq!(held(&conn), 0, "a new connection set memory aside");

        for id in 1_u64..=3 {
            client.write_all(&ping_frame(id, b"hello")?).await?;
            assert!(drive(&mut conn));
            let (answered, _) = read_reply(&mut client).await?;
            assert_eq!(answered, id);
            assert_eq!(held(&conn), 0, "kept what request {id} left");
        }
        Ok(())
    })
}

#[test]
fn a_connection_whose_request_is_with_a_shard_holds_nothing_meanwhile() -> TestResult {
    stopped_clock()?.block_on(async {
        let service = Arc::new(ReorderService {
            replies: Mutex::new(Vec::new()),
        });
        let (mut client, server_io) = duplex(8 * 1024);
        let shard = Arc::clone(&service);
        let context = make_context_with(shard, InFlight::default(), Connections::default());
        let mut conn = DuplexConn::new(server_io, context, None);

        client.write_all(&flow_get_frame(7, b"flow")?).await?;
        assert!(drive(&mut conn));
        let reply = service
            .replies
            .lock()
            .map_err(|_| "poisoned")?
            .pop()
            .ok_or("the request was not dispatched")?;
        assert_eq!(held(&conn), 0, "kept its buffers while a shard had it");

        // The shard answers: the reply is written, and what it grew in the
        // writer goes back too.
        reply(Ok(Term::text("found")));
        assert!(drive(&mut conn));
        let (answered, _) = read_reply(&mut client).await?;
        assert_eq!(answered, 7);
        assert_eq!(held(&conn), 0, "kept what the reply left");
        Ok(())
    })
}
