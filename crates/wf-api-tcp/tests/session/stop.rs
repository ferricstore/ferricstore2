//! A server told to stop (ADR-033), as Elixir's `prep_stop` stops its
//! listener: it takes no more connections, tells each open one to go
//! (`GOAWAY`, opcode 0x000A on lane 0 and request 0, carrying the grace),
//! still answers what its clients send meanwhile, and its stop ends once
//! every client went, or once the grace passed.

use std::net::TcpStream;
use std::sync::Arc;
use std::time::{Duration, Instant};

use wf_api_tcp::session::Server;

use super::typed::{Typed, map, reply};
use super::{Client, Running, Scripted, TestResult, info};

const PING: u16 = 0x0003;
const GOAWAY: u16 = 0x000A;

/// A listener on a loopback port, and the server serving it.
fn started() -> TestResult<(Running, Server)> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_io()
        .enable_time()
        .build()?;
    let listener = runtime.block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))?;
    let address = listener.local_addr()?;
    let server = {
        let _entered = runtime.enter();
        Server::start(
            listener,
            None,
            Arc::new(Scripted),
            Arc::new(info(address.port())),
        )
    };
    Ok((Running { runtime, address }, server))
}

/// A client whose connection the server has taken: it answered a `PING`.
fn served(running: &Running) -> TestResult<Client> {
    let mut client = Client::connect(running)?;
    let (status, _) = reply(&client.call(PING, 0, 0, &[])?.body)?;
    assert_eq!(status, 0);
    Ok(client)
}

#[test]
fn a_stopping_server_tells_its_clients_to_go_and_ends_once_they_went() -> TestResult {
    let (running, server) = started()?;
    let mut client = served(&running)?;
    let started = Instant::now();
    let stopping = running.runtime.spawn(server.drain(Duration::from_secs(30)));
    let goaway = client.receive()?;
    assert_eq!(
        (goaway.lane, goaway.opcode, goaway.request_id),
        (0, GOAWAY, 0)
    );
    assert_eq!(
        reply(&goaway.body)?,
        (
            0,
            map(&[
                ("reason", super::typed::bin("server_shutdown")),
                ("grace_ms", Typed::Int(30_000)),
                ("reconnect", Typed::Bool(true)),
            ])
        )
    );
    // No new connection is taken; the open one is still answered.
    assert!(
        TcpStream::connect(running.address).is_err(),
        "a stopping server took a new connection"
    );
    let (status, _) = reply(&client.call(PING, 0, 0, &[])?.body)?;
    assert_eq!(status, 0);
    drop(client);
    let open = running.runtime.block_on(stopping)?;
    assert_eq!(open, 0, "a connection was still open");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "the stop waited out its grace though its client went"
    );
    Ok(())
}

#[test]
fn a_stop_waits_for_a_client_that_stays_no_longer_than_its_grace() -> TestResult {
    let (running, server) = started()?;
    let mut client = served(&running)?;
    let started = Instant::now();
    let open = running
        .runtime
        .block_on(server.drain(Duration::from_millis(300)));
    let waited = started.elapsed();
    assert_eq!(open, 1, "the client that stayed is still open");
    assert!(
        waited >= Duration::from_millis(300) && waited < Duration::from_secs(10),
        "waited {waited:?} for a grace of 300 ms"
    );
    assert_eq!(client.receive()?.opcode, GOAWAY);
    Ok(())
}

#[test]
fn a_server_with_no_clients_stops_at_once() -> TestResult {
    let (running, server) = started()?;
    let started = Instant::now();
    let open = running
        .runtime
        .block_on(server.drain(Duration::from_secs(30)));
    assert_eq!(open, 0);
    assert!(started.elapsed() < Duration::from_secs(5));
    assert!(TcpStream::connect(running.address).is_err());
    Ok(())
}

/// What a server tells of its connections (ADR-051): its listener holds the
/// next one's slot while it waits, and that is no connection.
#[test]
fn a_server_tells_the_connections_it_holds_and_took() -> TestResult {
    let (running, server) = started()?;
    let gauge = server.gauge();
    // A count is read beside the listener, so it may be a moment old.
    let holds = |open: u64| -> TestResult {
        let until = Instant::now() + Duration::from_secs(10);
        while gauge.open() != open {
            if Instant::now() > until {
                return Err(format!("{} are open, not {open}", gauge.open()).into());
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    };
    holds(0)?;
    assert_eq!(gauge.accepted(), 0);
    let limits = info(running.address.port());
    assert_eq!(gauge.limit(), limits.connections.max);
    let first = served(&running)?;
    let second = served(&running)?;
    holds(2)?;
    drop(first);
    holds(1)?;
    assert_eq!(gauge.accepted(), 2);
    drop(second);
    let open = running
        .runtime
        .block_on(server.drain(Duration::from_secs(30)));
    assert_eq!((open, gauge.open()), (0, 0));
    Ok(())
}
