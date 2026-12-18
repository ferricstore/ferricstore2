//! A request's time (`request_timeout`): its sign-in must be checked and
//! its body must arrive within it, a command that would start after it
//! answers `deadline_exceeded` in its place, and a waiting claim ends at
//! it. A waiting claim also ends once its client is gone.

use std::time::{Duration, Instant};

use wf_api_http::server::Settings;

use super::client::{DEFAULT, JSON};
use super::{Running, TestResult, WAITING_CLAIM, eventually};

/// A request's time in the tests whose first command has to start within
/// it: long enough that a busy machine starts it in time.
const TIME: Duration = Duration::from_secs(1);

/// A listener whose requests have `timeout`.
fn timed(timeout: Duration) -> TestResult<Running> {
    Running::start(Settings {
        request_timeout: timeout,
        ..Settings::default()
    })
}

/// A sign-in waits for the node's password threads, and many sign-ins
/// can keep them busy. The wait is within the request's time: past it the
/// request is told the node cannot check a password now, and no longer
/// holds a place among the running batches.
#[test]
fn a_sign_in_not_checked_within_the_request_s_time_is_refused() -> TestResult {
    let time = Duration::from_millis(300);
    let running = timed(time)?;
    let mut client = running.client()?;
    let began = Instant::now();
    // "held:x": the node's password thread is busy until it is released.
    let ping = br#"{"commands":[["PING"]]}"#;
    let answer = client.post_as("Basic aGVsZDp4", JSON, ping)?;
    assert!(began.elapsed() >= time, "{:?}", began.elapsed());
    assert_eq!(answer.status, 503, "{}", answer.text());
    assert_eq!(
        answer.text(),
        r#"{"error":{"code":"authentication_unavailable"}}"#
    );
    running.node.release();
    Ok(())
}

#[test]
fn a_command_that_would_start_after_the_request_s_time_is_not_run() -> TestResult {
    let running = timed(TIME)?;
    let mut client = running.client()?;
    client.begin_post(r#"{"commands":[["FLOW.GET","held"],["FLOW.GET","f1"],["PING"]]}"#)?;
    eventually(|| running.node.asked() == ["held"])?;
    // The first read is held until the request's time is over: the
    // request began before its first command did, so that time has passed
    // once it has passed from here.
    std::thread::sleep(TIME + Duration::from_millis(20));
    running.node.release();
    let answer = client.answer()?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    let late = concat!(
        r#"{"error":{"code":"deadline_exceeded","message":"ERR request deadline exceeded","#,
        r#""retry_after_ms":0,"retryable":false,"safe_to_retry":false},"status":"error"}"#
    );
    assert_eq!(
        answer.text(),
        format!(
            concat!(
                r#"{{"results":[{{"status":"ok","value":"#,
                r#"{{"id":"held","state":"queued","version":3}}}},{late},{late}]}}"#
            ),
            late = late
        ),
        "a command that started is answered; the ones after it did not start"
    );
    assert_eq!(running.node.asked(), ["held"]);
    Ok(())
}

#[test]
fn a_waiting_claim_ends_at_the_request_s_time() -> TestResult {
    let running = timed(TIME)?;
    let mut client = running.client()?;
    let started = Instant::now();
    let answer = client.post(WAITING_CLAIM)?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(answer.text(), r#"{"results":[{"status":"ok","value":[]}]}"#);
    let took = started.elapsed();
    assert!(
        (TIME..TIME + Duration::from_secs(3)).contains(&took),
        "{took:?}"
    );
    assert_eq!(running.node.parked(), (1, 1), "the claim was cancelled");
    Ok(())
}

#[test]
fn a_waiting_claim_ends_once_its_client_is_gone() -> TestResult {
    let running = timed(Duration::from_secs(30))?;
    let mut client = running.client()?;
    client.begin_post(WAITING_CLAIM)?;
    eventually(|| running.node.parked() == (1, 0))?;
    client.hang_up()?;
    eventually(|| running.node.parked() == (1, 1))
}

#[test]
fn a_body_that_does_not_arrive_in_time_is_a_request_timeout() -> TestResult {
    let running = timed(Duration::from_millis(150))?;
    let mut client = running.client()?;
    client.send(
        format!(
            "POST /v1/commands HTTP/1.1\r\nHost: test.local\r\nAuthorization: {DEFAULT}\r\n\
             Content-Length: 100\r\n\r\n{{\"commands\":"
        )
        .as_bytes(),
    )?;
    let answer = client.answer()?;
    assert_eq!(answer.status, 408);
    assert_eq!(answer.text(), r#"{"error":{"code":"request_timeout"}}"#);
    assert_eq!(answer.header("cache-control"), Some("no-store"));
    // The rest of the body never came: the connection is closed.
    assert!(client.closed()?);
    Ok(())
}

#[test]
fn a_command_s_own_deadline_is_kept_too() -> TestResult {
    let running = timed(Duration::from_secs(30))?;
    let mut client = running.client()?;
    let get = wf_wire::operation::flow_code("FLOW.GET");
    // One millisecond after the epoch passed long ago.
    let answer = client.post(&format!(
        r#"{{"commands":[{{"command":"FLOW.GET","opcode":{get},"payload":{{"id":"f1","deadline_ms":1}}}}]}}"#
    ))?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    let results = answer.json()?;
    assert_eq!(results["results"][0]["status"], "error");
    assert_eq!(
        results["results"][0]["error"]["message"],
        "ERR native request deadline exceeded"
    );
    assert_eq!(running.node.asked(), Vec::<String>::new());
    Ok(())
}
