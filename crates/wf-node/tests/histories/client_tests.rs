//! What an answer says of its command (ADR-045): done, refused when the
//! answer says nothing ran, unknown otherwise.

use serde_json::Value;

use crate::client::first;
use crate::history::Outcome;

/// An answer of one failed command with `code` and `message`.
fn failed(code: &str, message: &str, safe: bool) -> String {
    format!(
        r#"{{"results":[{{"error":{{"code":"{code}","message":"{message}","retry_after_ms":0,"retryable":{safe},"safe_to_retry":{safe}}},"status":"error"}}]}}"#
    )
}

fn refused(outcome: &Outcome<Value>) -> bool {
    matches!(outcome, Outcome::Refused(_))
}

fn unknown(outcome: &Outcome<Value>) -> bool {
    matches!(outcome, Outcome::Unknown(_))
}

#[test]
fn a_command_that_ran_is_done_with_its_value() {
    assert_eq!(
        first(200, r#"{"results":[{"status":"ok","value":"OK"}]}"#),
        Outcome::Done(Value::String("OK".to_owned()))
    );
    assert_eq!(
        first(200, r#"{"results":[{"status":"ok","value":null}]}"#),
        Outcome::Done(Value::Null)
    );
}

#[test]
fn an_answer_that_says_nothing_ran_is_refused() {
    let reroute = failed(
        "reroute",
        "REROUTE this member does not lead the slot; refresh SHARDS",
        true,
    );
    assert!(refused(&first(200, &reroute)), "{reroute}");
    let busy = failed("busy", "BUSY flow shards are overloaded, retry later", true);
    assert!(refused(&first(200, &busy)), "{busy}");
    let late = failed("deadline_exceeded", "ERR deadline exceeded", false);
    assert!(refused(&first(200, &late)), "{late}");
    for message in ["ERR stale flow lease", "ERR flow already exists"] {
        let own = failed("error", message, false);
        assert!(refused(&first(200, &own)), "{own}");
    }
    for status in [400, 401, 503] {
        let whole = r#"{"error":{"code":"server_overloaded"}}"#;
        assert!(refused(&first(status, whole)), "{status}");
    }
}

#[test]
fn an_answer_that_cannot_say_whether_it_ran_is_unknown() {
    let stopped = failed("error", "ERR flow store unavailable", false);
    assert!(unknown(&first(200, &stopped)), "{stopped}");
    let other = failed("something_new", "a code this client does not know", false);
    assert!(unknown(&first(200, &other)), "{other}");
    let large = failed("bad_request", "ERR reply exceeds the response limit", false);
    assert!(unknown(&first(200, &large)), "{large}");
    let binary = failed("binary_reply", "ERR reply is not UTF-8", false);
    assert!(unknown(&first(200, &binary)), "{binary}");
    assert!(unknown(&first(
        500,
        r#"{"error":{"code":"internal_error"}}"#
    )));
    assert!(unknown(&first(200, "not json")));
    assert!(unknown(&first(200, r#"{"results":[]}"#)));
}
