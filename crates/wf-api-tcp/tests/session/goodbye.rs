//! How a connection the server ends says goodbye (ADR-071): its client
//! reads every answer it was given and then the end, though it had sent
//! more than the server read.

use std::io::{Read, Write};
use std::time::{Duration, Instant};

use wf_api_tcp::session::Connections;

use super::typed::{Typed, bin, encode, map, reply};
use super::{Client, TestResult, serving_connections};

const PING: u16 = 0x0003;
const COMMAND_EXEC: u16 = 0x0100;
const ANSWERS: u64 = 200;

/// Bytes that are no request end the connection. What the client sent after
/// them was unread as it closed, and the system then reset the connection:
/// the answers still on their way were lost, and a client on a Mac was not
/// even told that it closed.
#[test]
fn a_client_reads_its_answers_though_it_had_sent_more() -> TestResult {
    let running = serving_connections(Connections::default())?;
    let mut client = Client::connect(&running)?;
    let message = "m".repeat(4 * 1024);
    let echo = encode(&map(&[
        ("command", bin("PING")),
        ("args", Typed::List(vec![bin(&message)])),
    ]))?;
    for _ in 0..ANSWERS {
        client.send(COMMAND_EXEC, 0, 0, &echo)?;
    }
    client.stream.write_all(&vec![b'?'; 512 * 1024])?;
    for id in 1..=ANSWERS {
        let answer = client
            .receive()
            .map_err(|lost| format!("answer {id} of {ANSWERS}: {lost}"))?;
        assert_eq!(answer.request_id, id);
        assert_eq!(reply(&answer.body)?.0, 0);
    }
    let mut rest = Vec::new();
    client.stream.read_to_end(&mut rest)?;
    assert_eq!(rest.len(), 0, "more than the answers");
    Ok(())
}

/// A client that does not hang up keeps its place for a second at most.
#[test]
fn a_client_that_stays_gives_its_place_to_the_next() -> TestResult {
    let running = serving_connections(Connections {
        max: 1,
        ..Connections::default()
    })?;
    let mut stays = Client::connect(&running)?;
    assert_eq!(reply(&stays.call(PING, 0, 0, &[])?.body)?.0, 0);
    stays.stream.write_all(&[b'?'; 64])?;
    let mut rest = Vec::new();
    stays.stream.read_to_end(&mut rest)?;
    let began = Instant::now();
    let mut next = Client::connect(&running)?;
    assert_eq!(reply(&next.call(PING, 0, 0, &[])?.body)?.0, 0);
    let took = began.elapsed();
    assert!(took < Duration::from_secs(4), "it waited for {took:?}");
    drop(stays);
    Ok(())
}
