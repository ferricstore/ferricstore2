//! Connections: kept alive between requests, closed after their count of
//! requests and when they send nothing, held to the listener's limit, and
//! let finish when the listener stops.

use std::net::TcpStream;
use std::time::{Duration, Instant};

use wf_api_http::server::Settings;

use super::node::SLOW;
use super::{Running, TestResult, WAITING_CLAIM, eventually};

const PING: &str = r#"{"commands":[["PING"]]}"#;

#[test]
fn a_connection_serves_one_request_after_another() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    for _ in 0..5 {
        let answer = client.post(PING)?;
        assert_eq!(answer.status, 200);
        assert_eq!(answer.header("connection"), None, "kept alive");
    }
    // Two requests sent together are answered in order.
    client.begin_post(r#"{"commands":[["PING","one"]]}"#)?;
    client.begin_post(r#"{"commands":[["PING","two"]]}"#)?;
    assert_eq!(client.answer()?.json()?["results"][0]["value"], "one");
    assert_eq!(client.answer()?.json()?["results"][0]["value"], "two");
    Ok(())
}

#[test]
fn a_connection_closes_after_its_count_of_requests() -> TestResult {
    let settings = Settings {
        max_keepalive_requests: 3,
        ..Settings::default()
    };
    let running = Running::start(settings)?;
    let mut client = running.client()?;
    for _ in 0..2 {
        assert_eq!(client.post(PING)?.header("connection"), None);
    }
    let last = client.post(PING)?;
    assert_eq!(last.status, 200);
    assert_eq!(last.header("connection"), Some("close"));
    assert!(client.closed()?);
    // Refusals and probes count as well.
    let mut client = running.client()?;
    assert_eq!(
        client
            .request("GET", "/health", &[], b"")?
            .header("connection"),
        None
    );
    assert_eq!(
        client
            .request("GET", "/nope", &[], b"")?
            .header("connection"),
        None
    );
    let last = client.request("GET", "/health", &[], b"")?;
    assert_eq!(last.header("connection"), Some("close"));
    assert!(client.closed()?);
    Ok(())
}

#[test]
fn a_connection_that_sends_nothing_is_closed() -> TestResult {
    let settings = Settings {
        header_timeout: Duration::from_millis(200),
        ..Settings::default()
    };
    let running = Running::start(settings)?;
    // Nothing at all. The time is taken before the wait can begin, so
    // the wait seen here is never shorter than the listener's.
    let started = Instant::now();
    let mut silent = running.client()?;
    assert!(silent.closed()?, "closed, with no answer");
    assert!(
        started.elapsed() >= Duration::from_millis(150),
        "{:?}",
        started.elapsed()
    );
    // Part of a head.
    let mut slow = running.client()?;
    slow.send(b"POST /v1/commands HTTP/1.1\r\nHost: test.local\r\n")?;
    assert!(slow.closed()?);
    // Nothing after a request: the wait for the next one is the same.
    let mut idle = running.client()?;
    let started = Instant::now();
    assert_eq!(idle.post(PING)?.status, 200);
    assert!(idle.closed()?);
    assert!(
        started.elapsed() >= Duration::from_millis(150),
        "{:?}",
        started.elapsed()
    );
    Ok(())
}

#[test]
fn a_request_in_flight_outlasts_the_wait_for_a_head() -> TestResult {
    let settings = Settings {
        header_timeout: SLOW / 3,
        ..Settings::default()
    };
    let running = Running::start(settings)?;
    let mut client = running.client()?;
    let answer = client.post(r#"{"commands":[["FLOW.GET","slow"]]}"#)?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    Ok(())
}

#[test]
fn a_head_past_the_limits_is_refused_by_the_parser() -> TestResult {
    let running = Running::start(Settings::default())?;
    // A header block far past what a request needs. The parser's limit is
    // on what it holds while a head is incomplete, so a head somewhat past
    // it can still fit one read; this one cannot.
    let mut client = running.client()?;
    let filler = "x".repeat(300_000);
    let answer = client.request("GET", "/health", &[("X-Filler", &filler)], b"")?;
    assert_eq!(answer.status, 431);
    assert!(client.closed()?);
    // More headers than the parser takes.
    let mut client = running.client()?;
    let many: Vec<(String, &str)> = (0..101).map(|index| (format!("X-{index}"), "1")).collect();
    let many: Vec<(&str, &str)> = many
        .iter()
        .map(|(name, value)| (name.as_str(), *value))
        .collect();
    assert_eq!(client.request("GET", "/health", &many, b"")?.status, 431);
    // Not HTTP at all.
    let mut client = running.client()?;
    client.send(b"FSNP\x01\x00 not http\r\n\r\n")?;
    assert_eq!(client.answer()?.status, 400);
    Ok(())
}

/// More than a connection's buffers hold at both ends together, so a write
/// of it cannot end unless the node reads it.
const UNSENDABLE: usize = 16 * 1024 * 1024;

#[test]
fn a_request_refused_while_it_is_still_being_sent_is_answered_first() -> TestResult {
    let running = Running::start(Settings::default())?;
    // A head the parser gives up on long before it is all sent: the node
    // answers, then closes under the client's write.
    let mut client = running.client()?;
    let filler = "x".repeat(UNSENDABLE);
    let answer = client.request("GET", "/health", &[("X-Filler", &filler)], b"")?;
    assert_eq!(answer.status, 431);
    assert!(client.closed()?);
    // A body refused by its declared length, none of it read.
    let mut client = running.client()?;
    let answer = client.post(&" ".repeat(UNSENDABLE))?;
    assert_eq!(answer.status, 413);
    assert_eq!(answer.text(), r#"{"error":{"code":"body_too_large"}}"#);
    assert!(client.closed()?);
    Ok(())
}

#[test]
fn the_listener_holds_no_more_connections_than_its_limit() -> TestResult {
    let settings = Settings {
        max_connections: 1,
        ..Settings::default()
    };
    let running = Running::start(settings)?;
    let mut first = running.client()?;
    assert_eq!(first.post(PING)?.status, 200);
    // The second connects (the system takes it) but is not served while
    // the first is open.
    let mut second = running.client()?;
    second.begin_post(PING)?;
    second.read_timeout(Duration::from_millis(300))?;
    assert!(!second.closed()?, "not served, not closed");
    first.hang_up()?;
    second.read_timeout(Duration::from_secs(5))?;
    assert_eq!(second.answer()?.status, 200);
    Ok(())
}

#[test]
fn a_stopping_listener_lets_the_request_in_flight_finish_and_takes_no_more() -> TestResult {
    let mut running = Running::start(Settings::default())?;
    let mut busy = running.client()?;
    let mut idle = running.client()?;
    assert_eq!(idle.post(PING)?.status, 200);
    busy.begin_post(r#"{"commands":[["FLOW.GET","slow"],["PING"]]}"#)?;
    eventually(|| running.node.asked() == ["slow"])?;

    let open = running.drain(Duration::from_secs(5))?;
    assert_eq!(open, 0, "every connection closed within the grace");
    // The request in flight was answered whole, and told to close.
    let answer = busy.answer()?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(answer.json()?["results"][1]["value"], "PONG");
    assert!(busy.closed()?);
    // The idle connection was closed, and no new one is taken.
    assert!(idle.closed()?);
    assert!(
        TcpStream::connect(running.address).is_err(),
        "the port is closed"
    );
    Ok(())
}

#[test]
fn a_stopping_listener_ends_waiting_claims() -> TestResult {
    let mut running = Running::start(Settings::default())?;
    let mut waiting = running.client()?;
    waiting.begin_post(WAITING_CLAIM)?;
    eventually(|| running.node.parked() == (1, 0))?;
    let started = Instant::now();
    let open = running.drain(Duration::from_secs(5))?;
    assert_eq!(open, 0);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
    let answer = waiting.answer()?;
    assert_eq!(answer.text(), r#"{"results":[{"status":"ok","value":[]}]}"#);
    assert_eq!(running.node.parked(), (1, 1));
    Ok(())
}

#[test]
fn a_stop_past_its_grace_tells_what_is_still_open() -> TestResult {
    let mut running = Running::start(Settings::default())?;
    let mut busy = running.client()?;
    busy.begin_post(r#"{"commands":[["FLOW.GET","held"]]}"#)?;
    eventually(|| running.node.asked() == ["held"])?;
    let open = running.drain(Duration::from_millis(50))?;
    assert_eq!(open, 1, "the held read outlasted the grace");
    running.node.release();
    Ok(())
}

#[test]
fn an_answer_the_client_does_not_read_is_given_up() -> TestResult {
    let settings = Settings {
        idle_timeout: Duration::from_millis(200),
        ..Settings::default()
    };
    let mut running = Running::start(settings)?;
    // One answer of 40 MB, far more than the system holds for a client
    // that reads none of it.
    let mut client = running.client()?;
    let batch = format!(
        r#"{{"commands":[{}]}}"#,
        vec![r#"["FLOW.GET","big"]"#; 400].join(",")
    );
    client.begin_post(&batch)?;
    eventually(|| running.node.asked().len() >= 400)?;
    // The write stalls, and past the idle time the connection is dropped.
    // A stop lets an answer on its way finish, so it finds nothing open
    // only because this one was given up.
    assert_eq!(running.drain(Duration::from_secs(5))?, 0);
    Ok(())
}

/// While a request is in progress the connection does not read on and
/// hold what is pipelined behind it (EEF-CVE-2026-115701 in Cowboy, which
/// `ferricstore-http` tests for): the client's writes stall on full socket
/// buffers instead, and one client cannot fill the node's memory.
#[test]
fn pipelined_bytes_are_not_held_while_a_request_is_in_progress() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    client.begin_post(WAITING_CLAIM)?;
    eventually(|| running.node.parked() == (1, 0))?;
    let pipelined = vec![b'x'; 64 * 1024 * 1024];
    let taken = client.pour(&pipelined, Duration::from_secs(1))?;
    assert!(
        taken < pipelined.len() / 4,
        "the connection took {taken} of {} pipelined bytes",
        pipelined.len()
    );
    assert_eq!(running.node.parked(), (1, 0), "the claim still waits");
    Ok(())
}

/// What a listener tells of its connections and answers (ADR-051): it holds
/// the next connection's slot while it waits, and that is no connection.
#[test]
fn a_listener_tells_its_connections_and_its_answers() -> TestResult {
    let mut running = Running::start(Settings::default())?;
    let gauge = running.server.as_ref().ok_or("stopped")?.gauge();
    // A count is read beside the listener, so it may be a moment old.
    eventually(|| gauge.open() == 0)?;
    assert_eq!(gauge.accepted(), 0);
    assert_eq!(gauge.limit(), Settings::default().max_connections);
    assert_eq!(gauge.answers(), []);
    let (mut first, mut second) = (running.client()?, running.client()?);
    for _ in 0..3 {
        assert_eq!(first.post(PING)?.status, 200);
    }
    assert_eq!(second.request("GET", "/nope", &[], b"")?.status, 404);
    eventually(|| gauge.open() == 2)?;
    assert_eq!(gauge.accepted(), 2);
    assert_eq!(gauge.answers(), [(200, 3), (404, 1)]);
    drop(first);
    eventually(|| gauge.open() == 1)?;
    drop(second);
    assert_eq!(running.drain(Duration::from_secs(30))?, 0);
    // The last connection gives its slot back a moment after it closed.
    eventually(|| gauge.open() == 0)?;
    assert_eq!(gauge.accepted(), 2);
    Ok(())
}
