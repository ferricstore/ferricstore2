//! The connection limits Elixir's native listener keeps:
//! `native_idle_timeout_ms`, `native_send_timeout_ms`,
//! `native_max_response_bytes`, `native_max_outbound_bytes_per_connection`,
//! `native_max_global_inbound_buffer_bytes` and
//! `native_max_global_outbound_bytes` (4 Dec).

use std::io::{ErrorKind, Read};
use std::time::Duration;

use wf_api_tcp::session::Connections;
use wf_application::commands::queue::ServiceError;

use super::backpressure::create_many;
use super::connection_guards::closed;
use super::typed::{Typed, bin, encode, map, reply};
use super::{Client, TestResult, serving_connections};

const PING: u16 = 0x0003;
const COMMAND_EXEC: u16 = 0x0100;
const CREATE_MANY: u16 = 0x020F;

fn limits(change: impl FnOnce(&mut Connections)) -> Connections {
    let mut limits = Connections::default();
    change(&mut limits);
    limits
}

/// A text `PING` whose reply echoes `message`.
fn echo(message: &str) -> TestResult<Vec<u8>> {
    encode(&map(&[
        ("command", bin("PING")),
        ("args", Typed::List(vec![bin(message)])),
    ]))
}

#[test]
fn a_connection_silent_past_its_idle_timeout_is_closed() -> TestResult {
    let running = serving_connections(limits(|limits| {
        limits.idle_timeout = Duration::from_millis(100);
    }))?;
    let mut client = Client::connect(&running)?;
    assert_eq!(reply(&client.call(PING, 0, 0, &[])?.body)?.0, 0);
    std::thread::sleep(Duration::from_millis(400));
    assert!(
        closed(&mut client.stream)?,
        "an idle connection stayed open"
    );
    Ok(())
}

#[test]
fn the_idle_timeout_spares_a_connection_with_a_request_in_flight() -> TestResult {
    // Elixir: "idle timeout does not terminate an active blocking
    // request"; the slow create answers after 150 ms.
    let running = serving_connections(limits(|limits| {
        limits.idle_timeout = Duration::from_millis(50);
    }))?;
    let mut client = Client::connect(&running)?;
    let slow = client.send(CREATE_MANY, 3, 0, &create_many("slow1")?)?;
    assert_eq!(client.receive()?.request_id, slow);
    Ok(())
}

#[test]
fn a_reply_over_the_response_byte_limit_is_a_bad_request() -> TestResult {
    // Elixir: "all native command forms enforce the connection response
    // byte budget" (status 6).
    let running = serving_connections(limits(|limits| limits.max_response_bytes = 64))?;
    let mut client = Client::connect(&running)?;
    let answer = client.call(COMMAND_EXEC, 0, 0, &echo(&"x".repeat(128))?)?;
    let refused = ServiceError::BadRequest("ERR native response byte limit exceeded".to_owned());
    assert_eq!(answer.body, wf_api_tcp::response::service_error(&refused)?);
    assert_eq!(reply(&client.call(PING, 0, 0, &[])?.body)?.0, 0);
    Ok(())
}

#[test]
fn a_reply_past_the_connection_s_outbound_limit_closes_it() -> TestResult {
    // Elixir: "lane responses close a connection before crossing its
    // outbound byte ceiling".
    let running = serving_connections(limits(|limits| limits.max_outbound_bytes = 16))?;
    let mut client = Client::connect(&running)?;
    client.send(PING, 0, 0, &[])?;
    assert!(closed(&mut client.stream)?, "the reply was written");
    Ok(())
}

#[test]
fn a_reply_past_the_node_s_outbound_limit_closes_its_connection() -> TestResult {
    // Elixir: "lane responses close when global outbound capacity is
    // exhausted".
    let running = serving_connections(limits(|limits| limits.node_outbound_bytes = 16))?;
    let mut client = Client::connect(&running)?;
    client.send(PING, 0, 0, &[])?;
    assert!(closed(&mut client.stream)?, "the reply was written");
    Ok(())
}

#[test]
fn a_client_that_stops_reading_is_closed_after_the_send_timeout() -> TestResult {
    // Elixir's listener sends with `send_timeout` and `send_timeout_close`:
    // 32 echoes of 1 MiB fill the socket, and the client reads nothing for
    // a second.
    let running = serving_connections(limits(|limits| {
        limits.send_timeout = Duration::from_millis(200);
    }))?;
    let mut client = Client::connect(&running)?;
    // Before the server closes: macOS refuses the option (EINVAL) after.
    client
        .stream
        .set_read_timeout(Some(Duration::from_secs(5)))?;
    let body = echo(&"m".repeat(1024 * 1024))?;
    for request in 0..32 {
        // A slow machine may still send when the time is up.
        if client.send(COMMAND_EXEC, request, 0, &body).is_err() {
            break;
        }
    }
    std::thread::sleep(Duration::from_secs(1));
    let mut buffer = vec![0; 1 << 20];
    let mut read = 0_usize;
    loop {
        match client.stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => read = read.saturating_add(count),
            Err(error) if error.kind() == ErrorKind::ConnectionReset => break,
            Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                return Err(format!("still open after {read} bytes").into());
            }
            Err(error) => return Err(error.into()),
        }
    }
    assert!(read < 32 << 20, "every reply was written: {read} bytes");
    Ok(())
}

#[test]
fn past_the_node_s_inbound_limit_a_reader_waits_for_bytes_to_leave() -> TestResult {
    // Elixir's `native_max_global_inbound_buffer_bytes` bounds every
    // connection's request bytes together. The node holds a reader back,
    // as at its own limit (ADR-017): the second client's PING is read
    // only once the first client's slow create, holding the node's 16
    // bytes, was answered.
    let running = serving_connections(limits(|limits| limits.node_inbound_bytes = 16))?;
    let mut first = Client::connect(&running)?;
    let mut second = Client::connect(&running)?;
    let slow = first.send(CREATE_MANY, 3, 0, &create_many("slow1")?)?;
    std::thread::sleep(Duration::from_millis(30));
    assert_eq!(reply(&second.call(PING, 0, 0, &[])?.body)?.0, 0);
    first
        .stream
        .set_read_timeout(Some(Duration::from_millis(20)))?;
    assert_eq!(first.receive()?.request_id, slow, "the PING was read first");
    Ok(())
}
