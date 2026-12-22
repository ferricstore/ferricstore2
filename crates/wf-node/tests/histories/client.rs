//! Commands to one member over HTTP (ADR-045), each request on a connection
//! of its own, and what an answer says of each command: done, refused
//! (nothing ran) or unknown.

use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::time::Duration;

use serde_json::Value;

use crate::history::Outcome;

/// How long a client waits for an answer, unless it says otherwise, before
/// its outcome is unknown.
pub(crate) const WAIT: Duration = Duration::from_secs(5);

/// How long a client waits to connect; nothing is sent until it has.
const CONNECT: Duration = Duration::from_secs(1);

/// "default:", the user every node has, with no password.
const DEFAULT: &str = "Basic ZGVmYXVsdDo=";

/// The refusal of a node that could not make a decision durable, or has
/// stopped: the command may have run.
const UNAVAILABLE: &str = "ERR flow store unavailable";

/// The `bad_request` of a command that ran but whose answer would pass the
/// node's response limit.
const TOO_LARGE: &str = "ERR reply exceeds the response limit";

/// Where a client sends a command: the member with this HTTP port, whose
/// answer it waits for this long.
#[derive(Clone, Copy)]
pub(crate) struct To {
    pub(crate) port: u16,
    pub(crate) wait: Duration,
}

impl From<u16> for To {
    fn from(port: u16) -> Self {
        Self { port, wait: WAIT }
    }
}

/// Sends `command` to a member.
pub(crate) fn send(to: impl Into<To>, command: &[String]) -> Outcome<Value> {
    let To { port, wait } = to.into();
    let body = serde_json::json!({ "commands": [command] }).to_string();
    match exchange(port, "POST /v1/commands", &body, wait) {
        Exchange::NotSent(why) => Outcome::Refused(why),
        Exchange::Lost(why) => Outcome::Unknown(why),
        Exchange::Answered(status, answer) => first(status, &answer),
    }
}

/// Sends `commands` in one request: each one's outcome, or why the request
/// had none.
pub(crate) fn batch(
    port: u16,
    commands: &[Vec<String>],
    wait: Duration,
) -> Result<Vec<Outcome<Value>>, String> {
    let body = serde_json::json!({ "commands": commands }).to_string();
    match exchange(port, "POST /v1/commands", &body, wait) {
        Exchange::NotSent(why) | Exchange::Lost(why) => Err(why),
        Exchange::Answered(status, answer) => {
            answers(status, &answer).map_err(|outcome| format!("{outcome:?}"))
        }
    }
}

/// The status a probe of `path` answers, if it answers within a second.
pub(crate) fn probe(port: u16, path: &str) -> Option<u16> {
    match exchange(port, &format!("GET {path}"), "", Duration::from_secs(1)) {
        Exchange::Answered(status, _) => Some(status),
        Exchange::NotSent(_) | Exchange::Lost(_) => None,
    }
}

/// How a request went.
enum Exchange {
    /// No connection; nothing was sent.
    NotSent(String),
    /// Sent, but no whole answer came.
    Lost(String),
    /// The answer's status and body.
    Answered(u16, String),
}

fn exchange(port: u16, line: &str, body: &str, wait: Duration) -> Exchange {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let mut stream = match TcpStream::connect_timeout(&address, CONNECT) {
        Ok(stream) => stream,
        Err(error) => return Exchange::NotSent(format!("connect: {error}")),
    };
    let request = format!(
        "{line} HTTP/1.1\r\nHost: localhost\r\nAuthorization: {DEFAULT}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    let sent = stream
        .set_read_timeout(Some(wait))
        .and_then(|()| stream.write_all(request.as_bytes()));
    if let Err(error) = sent {
        return Exchange::Lost(format!("send: {error}"));
    }
    let mut answer = String::new();
    if let Err(error) = stream.read_to_string(&mut answer) {
        return Exchange::Lost(format!("answer: {error}"));
    }
    let Some((head, body)) = answer.split_once("\r\n\r\n") else {
        return Exchange::Lost(format!("no whole answer: {answer:?}"));
    };
    match head
        .split(' ')
        .nth(1)
        .and_then(|status| status.parse().ok())
    {
        Some(status) => Exchange::Answered(status, body.to_owned()),
        None => Exchange::Lost(format!("no status: {head:?}")),
    }
}

/// What an answer of `status` with `body` says of its first command.
pub(crate) fn first(status: u16, body: &str) -> Outcome<Value> {
    match answers(status, body) {
        Ok(outcomes) => outcomes
            .into_iter()
            .next()
            .unwrap_or_else(|| Outcome::Unknown(format!("no result in {body}"))),
        Err(outcome) => outcome,
    }
}

/// Each command's outcome in an answer, or the outcome of every command
/// of a request refused whole: a refused request ran nothing, except one
/// answered 500, which may have failed after commands ran.
fn answers(status: u16, body: &str) -> Result<Vec<Outcome<Value>>, Outcome<Value>> {
    if status != 200 {
        let why = format!("HTTP {status}: {body}");
        return Err(if status == 500 {
            Outcome::Unknown(why)
        } else {
            Outcome::Refused(why)
        });
    }
    let answer: Value = serde_json::from_str(body)
        .map_err(|error| Outcome::Unknown(format!("unreadable answer: {error}")))?;
    let results = answer
        .get("results")
        .and_then(Value::as_array)
        .ok_or_else(|| Outcome::Unknown(format!("no results in {body}")))?;
    Ok(results.iter().map(result).collect())
}

/// One command's outcome: done; refused when the error says nothing ran
/// (`reroute`, `busy`, `deadline_exceeded`, a malformed command, or the
/// command's own refusal); unknown otherwise, as for an answer too large
/// to send and one the plain envelope cannot carry, whose commands ran.
fn result(value: &Value) -> Outcome<Value> {
    if value.get("status").and_then(Value::as_str) == Some("ok") {
        return Outcome::Done(value.get("value").cloned().unwrap_or(Value::Null));
    }
    let error = value.get("error");
    let text = |key: &str| {
        error
            .and_then(|error| error.get(key))
            .and_then(Value::as_str)
    };
    let message = text("message").unwrap_or_default().to_owned();
    match text("code") {
        Some("reroute" | "busy" | "deadline_exceeded") => Outcome::Refused(message),
        Some("bad_request") if message != TOO_LARGE => Outcome::Refused(message),
        Some("error") if message != UNAVAILABLE => Outcome::Refused(message),
        _ => Outcome::Unknown(format!("{value}")),
    }
}
