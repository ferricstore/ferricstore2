//! What waits for a Flow in the name of a user (ADR-062) waits only while the
//! user may do what it did as it began, on every transport.

use std::thread::{sleep, spawn};
use std::time::{Duration, Instant};

use serde_json::json;

use super::TestResult;
use super::issued::{Login, SCALER, claim, issue, node};
use super::logins::{Native, Node, wall_ms};

/// Long enough for a claim to be waiting.
const SETTLED: Duration = Duration::from_millis(500);

const SUBSCRIBE: (u16, u8) = (0x025D, FLAG_CUSTOM_PAYLOAD);
const FLAG_CUSTOM_PAYLOAD: u8 = 0x02;

/// A subscription to the due Flows of type `mail` in `acme:2`: beside the
/// claims in `acme:1`, since it goes on and could take what is theirs.
fn subscription() -> TestResult<Vec<u8>> {
    let mut body = vec![0xA1];
    body.extend_from_slice(&7_u64.to_be_bytes());
    body.extend_from_slice(&10_u32.to_be_bytes());
    body.extend_from_slice(&1_u32.to_be_bytes());
    body.push(0x91);
    let bin = |bytes: &[u8], body: &mut Vec<u8>| -> TestResult {
        body.extend_from_slice(&u32::try_from(bytes.len())?.to_be_bytes());
        body.extend_from_slice(bytes);
        Ok(())
    };
    bin(b"mail", &mut body)?;
    bin(b"queued", &mut body)?;
    bin(b"w1", &mut body)?;
    body.extend_from_slice(&30_000_i64.to_be_bytes());
    body.extend_from_slice(&1_i64.to_be_bytes());
    body.extend_from_slice(&(-1_i64).to_be_bytes());
    body.push(0);
    body.extend_from_slice(&0_i64.to_be_bytes());
    body.extend_from_slice(&i64::MIN.to_be_bytes());
    // One partition, and jobs alone in the reply.
    body.extend_from_slice(&[1, 1]);
    bin(b"acme:2", &mut body)?;
    Ok(body)
}

fn create(node: &Node, id: &str, partition: &str) -> TestResult {
    node.admin(&["FLOW.CREATE", id, "TYPE", "mail", "PARTITION", partition])?;
    Ok(())
}

/// The three ways a worker waits for a Flow.
struct Waiting {
    native: Native,
    pushed: Native,
    http: std::thread::JoinHandle<Result<serde_json::Value, String>>,
}

/// Starts all three for `login`.
fn wait(node: &Node, login: &Login) -> TestResult<Waiting> {
    let mut native = login.connect(node.native)?;
    native.send(&claim())?;
    let mut pushed = login.connect(node.native)?;
    pushed.frame(SUBSCRIBE, &subscription()?)?;
    let (status, why) = pushed.answer()?.ok_or("closed")?;
    assert_eq!(status, 0, "{why}");
    let (port, basic) = (
        node.http,
        super::logins::basic(&login.name, &login.password),
    );
    let http = spawn(move || {
        let body = json!({ "commands": [claim()] }).to_string();
        let (status, answer) =
            super::http::post(port, Some(&basic), &body).map_err(|error| error.to_string())?;
        if status != 200 {
            return Err(format!("{status} {answer}"));
        }
        serde_json::from_str(&answer).map_err(|error| error.to_string())
    });
    sleep(SETTLED);
    Ok(Waiting {
        native,
        pushed,
        http,
    })
}

/// A right taken from the issuer, or the end it is given, ends what waits
/// in the name of its logins at once: nothing is handed over after it.
#[test]
fn what_waits_ends_with_the_right_to_it() -> TestResult {
    let node = node("waits-right")?;
    let login = issue(&node, "600")?;
    let mut waiting = wait(&node, &login)?;
    node.admin(&["ACL", "SETUSER", "scaler", "-flow.claim_due"])?;
    let began = Instant::now();
    create(&node, "f1", "acme:1")?;
    create(&node, "f2", "acme:2")?;

    let (status, taken) = waiting.native.answer()?.ok_or("closed")?;
    assert!(status == 0 && !taken.contains("f1"), "{status} {taken}");
    let answer = waiting.http.join().map_err(|_| "the request failed")??;
    assert_eq!(answer["results"][0], json!({ "status": "ok", "value": [] }));
    let (_, told) = waiting.pushed.answer()?.ok_or("closed")?;
    assert!(told.contains("NOPERM"), "{told}");
    let took = began.elapsed();
    assert!(took < Duration::from_secs(2), "told after {took:?}");
    assert_eq!(node.state("f1")?, "queued");
    let of_push = node.admin(&["FLOW.GET", "f2", "PARTITION", "acme:2"])?;
    assert_eq!(of_push["state"], "queued");

    // The connection goes on; what it asks for next is refused.
    assert_eq!(waiting.native.call(&["PING"])?.0, 0);
    let (status, why) = waiting.native.call(&claim())?;
    assert!(status != 0 && why.contains("NOPERM"), "{status} {why}");
    Ok(())
}

/// Another change of the issuer that leaves the login its rights ends no
/// subscription, and a renewal ends no claim, over HTTP either.
#[test]
fn what_waits_goes_on_while_the_login_is_renewed() -> TestResult {
    let node = node("waits-renewed")?;
    let login = issue(&node, "2")?;
    let began = Instant::now();
    let mut waiting = wait(&node, &login)?;
    let renewed = node.run(SCALER, &["ACL", "RENEW", &login.name, "TTL", "600"])?;
    assert_eq!(renewed["status"], "ok", "{renewed}");
    sleep(Duration::from_millis(3_000).saturating_sub(began.elapsed()));
    for (id, partition) in [("f1", "acme:1"), ("f2", "acme:1"), ("f3", "acme:2")] {
        create(&node, id, partition)?;
    }
    let (status, taken) = waiting.native.answer()?.ok_or("closed")?;
    assert!(status == 0 && taken.contains('f'), "{status} {taken}");
    let answer = waiting.http.join().map_err(|_| "the request failed")??;
    let taken = answer["results"][0]["value"].as_array().map(Vec::len);
    assert_eq!(taken, Some(1), "{answer}");
    let (status, pushed) = waiting.pushed.answer()?.ok_or("closed")?;
    assert!(status == 0 && pushed.contains("f3"), "{status} {pushed}");

    node.admin(&["ACL", "SETUSER", "scaler", "+ping"])?;
    sleep(SETTLED);
    create(&node, "f4", "acme:2")?;
    let (status, pushed) = waiting.pushed.answer()?.ok_or("closed")?;
    assert!(status == 0 && pushed.contains("f4"), "{status} {pushed}");
    Ok(())
}

/// The commands of one request run with the rights their user has by then: a
/// claim after a change waits as one of a new request would.
#[test]
fn a_later_claim_of_a_request_waits_with_the_rights_of_then() -> TestResult {
    let node = node("waits-batch")?;
    let login = issue(&node, "600")?;
    let (port, basic) = (
        node.http,
        super::logins::basic(&login.name, &login.password),
    );
    let asked = spawn(move || {
        let body = json!({ "commands": [claim(), claim()] }).to_string();
        let answer = super::http::post(port, Some(&basic), &body);
        answer.map_err(|error| error.to_string())
    });
    sleep(SETTLED);
    node.admin(&["ACL", "SETUSER", "scaler", "+info"])?;
    sleep(SETTLED);
    create(&node, "f1", "acme:1")?;
    let (status, answer) = asked.join().map_err(|_| "the request failed")??;
    assert_eq!(status, 200, "{answer}");
    let answer: serde_json::Value = serde_json::from_str(&answer)?;
    let taken = |at: usize| answer["results"][at]["value"].as_array().map(Vec::len);
    assert_eq!([taken(0), taken(1)], [Some(0), Some(1)], "{answer}");
    Ok(())
}

/// An end given to the issuer later is the end of its logins' connections
/// too, idle or waiting.
#[test]
fn a_connection_closes_at_the_end_its_issuer_is_given() -> TestResult {
    let node = node("waits-shortened")?;
    let login = issue(&node, "600")?;
    let mut idle = login.connect(node.native)?;
    let mut waiting = login.connect(node.native)?;
    waiting.send(&claim())?;
    sleep(SETTLED);
    let ends = format!("expireat:{}", wall_ms()?.saturating_add(1_500));
    let began = Instant::now();
    node.admin(&["ACL", "SETUSER", "scaler", &ends])?;
    for client in [&mut idle, &mut waiting] {
        client.closed()?;
        let took = began.elapsed();
        assert!(took > Duration::from_millis(1_300), "{took:?}");
        assert!(took < Duration::from_millis(3_500), "{took:?}");
    }
    Ok(())
}

/// How many requests a connection may have under way.
const UNDER_WAY: usize = 4_096;

/// Connections of `login` that each stopped in the middle of something: in a
/// request's header, before its body, and with one request more than may be
/// under way.
fn stalled(node: &Node, login: &Login) -> TestResult<[Native; 3]> {
    let mut clients = [
        login.connect(node.native)?,
        login.connect(node.native)?,
        login.connect(node.native)?,
    ];
    let [header, body, full] = &mut clients;
    header.begin(1)?;
    body.begin(24)?;
    for _ in 0..=UNDER_WAY {
        full.send(&claim())?;
    }
    Ok(clients)
}

/// A client that stops in the middle of a request is turned away with its
/// login all the same, at its end or once it is revoked.
#[test]
fn a_connection_closes_with_its_login_in_the_middle_of_a_request() -> TestResult {
    let node = node("waits-stalled")?;
    let login = issue(&node, "3")?;
    let began = Instant::now();
    for (at, client) in stalled(&node, &login)?.iter_mut().enumerate() {
        client.closed()?;
        let took = began.elapsed();
        assert!(took < Duration::from_secs(5), "{at}: {took:?}");
    }
    let login = issue(&node, "600")?;
    let mut clients = stalled(&node, &login)?;
    sleep(SETTLED);
    node.run(SCALER, &["ACL", "REVOKE", &login.name])?;
    let began = Instant::now();
    for (at, client) in clients.iter_mut().enumerate() {
        client.closed()?;
        let took = began.elapsed();
        assert!(took < Duration::from_secs(2), "{at}: {took:?}");
    }
    Ok(())
}
