//! A body's read time starts once the connection admits it, as the plain
//! reader's does, not when its header arrived.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use rustls::pki_types::ServerName;
use tokio::io::{AsyncWriteExt, duplex};
use wf_application::commands::flow::Term;

use super::super::super::super::{Connections, InFlight};
use super::{
    ReorderService, TestResult, flow_get_frame, make_context_with, read_reply, run_tls, tls_pair,
};

#[test]
fn a_body_waiting_for_admission_gets_its_own_read_time() -> TestResult {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    rt.block_on(async {
        let frame_timeout = Duration::from_millis(500);
        let service = Arc::new(ReorderService {
            replies: Mutex::new(Vec::new()),
        });
        let (tls, connector) = tls_pair()?;
        let (client_io, server_io) = duplex(16 * 1024);
        let srv_service = Arc::clone(&service);
        let server = tokio::spawn(async move {
            if let Ok(stream) = tls.acceptor().accept(server_io).await {
                let in_flight = InFlight {
                    requests: 1,
                    ..InFlight::default()
                };
                let connections = Connections {
                    frame_timeout,
                    ..Connections::default()
                };
                let ctx = make_context_with(srv_service, in_flight, connections);
                run_tls(stream, ctx, None).await;
            }
        });
        let mut client = connector
            .connect(ServerName::try_from("localhost")?, client_io)
            .await?;
        // The first request holds the connection's one in-flight slot.
        client.write_all(&flow_get_frame(1, b"first")?).await?;
        client.flush().await?;
        tokio::time::sleep(Duration::from_millis(50)).await;
        // The second's header and half its body arrive; it waits for the
        // slot longer than a frame may take.
        let second = flow_get_frame(2, b"second-flow-id")?;
        let (head, tail) = second.split_at(30);
        client.write_all(head).await?;
        client.flush().await?;
        tokio::time::sleep(frame_timeout.saturating_mul(2)).await;
        let first = service
            .replies
            .lock()
            .map_err(|_| "poisoned")?
            .pop()
            .ok_or("first request not dispatched")?;
        first(Ok(Term::text("first")));
        let (id, _) = tokio::time::timeout(Duration::from_secs(2), read_reply(&mut client))
            .await
            .map_err(|_| "first reply timed out")??;
        assert_eq!(id, 1);
        // The rest of the body comes well within a frame's time.
        tokio::time::sleep(Duration::from_millis(20)).await;
        client.write_all(tail).await?;
        client.flush().await?;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let second = service
            .replies
            .lock()
            .map_err(|_| "poisoned")?
            .pop()
            .ok_or("the server dropped the admitted request's body")?;
        second(Ok(Term::text("second")));
        let (id, _) = tokio::time::timeout(Duration::from_secs(2), read_reply(&mut client))
            .await
            .map_err(|_| "second reply timed out")??;
        assert_eq!(id, 2);
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .map_err(|_| "run_tls did not exit")??;
        Ok(())
    })
}
