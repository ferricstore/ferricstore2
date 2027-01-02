//! A login that ends (ADR-062), through the binary: its connections are
//! closed at that time, also one that is idle or waits for a Flow, and what
//! it waited for is left for another.

use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use wf_application::authorization::base64url;

use super::http::{DEFAULT, http_port, post};
use super::{TestResult, data_dir, ready, with_port};

/// How long the logins of these tests last: long enough to sign in and
/// start to wait; on a busy machine that may take one of the longer.
const LASTS: [Duration; 3] = [
    Duration::from_secs(4),
    Duration::from_secs(12),
    Duration::from_secs(36),
];
/// How much later than its end a login may still be noticed.
const LATE: Duration = Duration::from_secs(3);

pub(super) fn wall_ms() -> TestResult<u64> {
    let since = SystemTime::now().duration_since(UNIX_EPOCH)?;
    Ok(u64::try_from(since.as_millis())?)
}

/// How long until `at_ms` on the wall's clock.
fn until(at_ms: u64) -> TestResult<Duration> {
    Ok(Duration::from_millis(at_ms.saturating_sub(wall_ms()?)))
}

/// A node with its native and its HTTP port, stopped when dropped.
pub(super) struct Node {
    child: std::process::Child,
    dir: std::path::PathBuf,
    pub(super) native: u16,
    pub(super) http: u16,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _killed = self.child.kill();
        let _waited = self.child.wait();
        let _removed = std::fs::remove_dir_all(&self.dir);
    }
}

impl Node {
    pub(super) fn start(tag: &str) -> TestResult<Self> {
        let dir = data_dir(tag)?;
        let on = [
            ("FERRICSTORE_HTTP_ENABLED", "true"),
            ("FERRICSTORE_HTTP_PORT", "0"),
        ];
        let (child, line) = ready(&dir, false, &on)?;
        let http = http_port(&line).ok_or("no http_port")?;
        let (child, native) = with_port((child, line))?;
        Ok(Self {
            child,
            dir,
            native,
            http,
        })
    }

    /// What one command answers `user` over HTTP.
    pub(super) fn run(&self, user: Option<(&str, &str)>, command: &[&str]) -> TestResult<Value> {
        let basic = user.map_or_else(|| DEFAULT.to_owned(), |(name, secret)| basic(name, secret));
        let body = json!({ "commands": [command] }).to_string();
        let (status, answer) = post(self.http, Some(&basic), &body)?;
        if status != 200 {
            return Ok(json!({ "refused": status }));
        }
        let mut answer: Value = serde_json::from_str(&answer)?;
        Ok(answer["results"][0].take())
    }

    /// As [`Self::run`] for `default`, and refuses a refusal.
    pub(super) fn admin(&self, command: &[&str]) -> TestResult<Value> {
        let mut answer = self.run(None, command)?;
        if answer["status"] == "ok" {
            Ok(answer["value"].take())
        } else {
            Err(format!("{command:?}: {answer}").into())
        }
    }

    /// The state of Flow `id` in partition `acme:1`.
    pub(super) fn state(&self, id: &str) -> TestResult<String> {
        let flow = self.admin(&["FLOW.GET", id, "PARTITION", "acme:1"])?;
        Ok(flow["state"].as_str().ok_or("no state")?.to_owned())
    }
}

/// The `Authorization` of `name` with `secret`.
pub(super) fn basic(name: &str, secret: &str) -> String {
    let mut text = base64url::encode(format!("{name}:{secret}").as_bytes())
        .replace('-', "+")
        .replace('_', "/");
    while !text.len().is_multiple_of(4) {
        text.push('=');
    }
    format!("Basic {text}")
}

/// A connection of the native protocol that sends commands as text.
pub(super) struct Native {
    stream: TcpStream,
    sent: u64,
}

fn text(out: &mut Vec<u8>, value: &str) -> TestResult {
    out.push(4);
    out.extend_from_slice(&u32::try_from(value.len())?.to_be_bytes());
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

impl Native {
    pub(super) fn connect(port: u16) -> TestResult<Self> {
        let stream = TcpStream::connect(("127.0.0.1", port))?;
        // Once, here: a Mac refuses it on a connection the node closed. The
        // longest of [`LASTS`] may be ahead.
        stream.set_read_timeout(Some(Duration::from_secs(60)))?;
        Ok(Self { stream, sent: 0 })
    }

    /// Sends `command`, whose answer is not read.
    pub(super) fn send(&mut self, command: &[&str]) -> TestResult {
        let (name, args) = command.split_first().ok_or("no command")?;
        let mut body = vec![6];
        body.extend_from_slice(&2_u32.to_be_bytes());
        body.extend_from_slice(&7_u32.to_be_bytes());
        body.extend_from_slice(b"command");
        text(&mut body, name)?;
        body.extend_from_slice(&4_u32.to_be_bytes());
        body.extend_from_slice(b"args");
        body.push(5);
        body.extend_from_slice(&u32::try_from(args.len())?.to_be_bytes());
        for arg in args {
            text(&mut body, arg)?;
        }
        self.frame((0x0100, 0), &body)
    }

    /// Sends the first `length` bytes of a request, and no more of it.
    pub(super) fn begin(&mut self, length: usize) -> TestResult {
        let mut frame = b"FSNP\x01\0\0\0\0\0\x01\0".to_vec();
        frame.extend_from_slice(&u64::MAX.to_be_bytes());
        frame.extend_from_slice(&100_u32.to_be_bytes());
        Ok(self
            .stream
            .write_all(frame.get(..length).ok_or("a longer header")?)?)
    }

    /// Sends one request of `opcode` and `flags`.
    pub(super) fn frame(&mut self, (opcode, flags): (u16, u8), body: &[u8]) -> TestResult {
        self.sent = self.sent.saturating_add(1);
        let mut frame = vec![b'F', b'S', b'N', b'P', 1, flags];
        frame.extend_from_slice(&0_u32.to_be_bytes());
        frame.extend_from_slice(&opcode.to_be_bytes());
        frame.extend_from_slice(&self.sent.to_be_bytes());
        frame.extend_from_slice(&u32::try_from(body.len())?.to_be_bytes());
        frame.extend_from_slice(body);
        Ok(self.stream.write_all(&frame)?)
    }

    /// The next answer's status and what it says; `None` once the node
    /// closed the connection.
    pub(super) fn answer(&mut self) -> TestResult<Option<(u16, String)>> {
        let mut header = [0_u8; 24];
        match self.stream.read_exact(&mut header) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::UnexpectedEof => return Ok(None),
            Err(error) if error.kind() == ErrorKind::ConnectionReset => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        let length = header.get(20..24).ok_or("short header")?;
        let mut body = vec![0; usize::try_from(u32::from_be_bytes(length.try_into()?))?];
        self.stream.read_exact(&mut body)?;
        let (status, value) = body.split_at_checked(2).ok_or("short answer")?;
        Ok(Some((
            u16::from_be_bytes(status.try_into()?),
            String::from_utf8_lossy(value).into_owned(),
        )))
    }

    pub(super) fn call(&mut self, command: &[&str]) -> TestResult<(u16, String)> {
        self.send(command)?;
        self.answer()?.ok_or_else(|| "closed".into())
    }

    /// Waits until the node closes the connection, reading what it still
    /// answers; how long that took.
    pub(super) fn closed(&mut self) -> TestResult<Duration> {
        let waiting = Instant::now();
        while self.answer()?.is_some() {}
        Ok(waiting.elapsed())
    }
}

/// Runs `test` with a login that lasts long enough: one that says `None`
/// was not ready before its login ended, and is run with the next.
fn lasting(test: impl Fn(Duration) -> TestResult<Option<()>>) -> TestResult {
    for lasts in LASTS {
        if test(lasts)?.is_some() {
            return Ok(());
        }
    }
    Err("this machine takes too long to sign in".into())
}

/// A connection of `w1`, with the 'PING' it answered; `None` when its login
/// ended before.
fn signed_in(node: &Node, ends: u64) -> TestResult<Option<Native>> {
    let mut client = Native::connect(node.native)?;
    for command in [&["AUTH", "w1", "s3cret"][..], &["PING"]] {
        client.send(command)?;
        match client.answer()? {
            Some((0, _)) => {}
            _ if until(ends)?.is_zero() => return Ok(None),
            refused => return Err(format!("{command:?}: {refused:?}").into()),
        }
    }
    Ok(Some(client))
}

/// A user who works in `acme:*` until `lasts` from now; when that is.
fn worker(node: &Node, lasts: Duration) -> TestResult<u64> {
    let ends = wall_ms()?.saturating_add(u64::try_from(lasts.as_millis())?);
    let expires = format!("expireat:{ends}");
    node.admin(&[
        "ACL", "SETUSER", "w1", "on", ">s3cret", "~acme:*", "+@flow", "+ping", &expires,
    ])?;
    Ok(ends)
}

const CLAIM: [&str; 9] = [
    "FLOW.CLAIM_DUE",
    "mail",
    "WORKER",
    "w1",
    "PARTITION",
    "acme:1",
    "BLOCK",
    "15000",
    "LEASE_MS",
];

fn claim() -> Vec<&'static str> {
    CLAIM.iter().copied().chain(["60000"]).collect()
}

/// Says how a connection closed at `ends`: not before it, and soon after.
fn check_closed(client: &mut Native, ends: u64, what: &str) -> TestResult {
    let left = until(ends)?;
    let took = client.closed()?;
    let early = Duration::from_millis(20);
    if took.saturating_add(early) < left {
        return Err(format!("{what} closed after {took:?}, {left:?} before its end").into());
    }
    if took > left.saturating_add(LATE) {
        return Err(format!("{what} closed after {took:?}, {left:?} were left").into());
    }
    Ok(())
}

#[test]
fn a_connection_closes_when_its_login_ends() -> TestResult {
    lasting(|lasts| {
        let node = Node::start("login-idle")?;
        let ends = worker(&node, lasts)?;
        let Some(mut idle) = signed_in(&node, ends)? else {
            return Ok(None);
        };
        check_closed(&mut idle, ends, "an idle connection")?;
        // It cannot come back.
        let mut again = Native::connect(node.native)?;
        let (status, why) = again.call(&["AUTH", "w1", "s3cret"])?;
        assert_ne!(status, 0, "{why}");
        Ok(Some(()))
    })
}

#[test]
fn a_claim_that_waits_takes_nothing_once_its_login_ended() -> TestResult {
    lasting(|lasts| {
        let node = Node::start("login-waits")?;
        let ends = worker(&node, lasts)?;
        let Some(mut waiting) = signed_in(&node, ends)? else {
            return Ok(None);
        };
        waiting.send(&claim())?;
        check_closed(&mut waiting, ends, "a connection that waits for a Flow")?;
        node.admin(&["FLOW.CREATE", "f1", "TYPE", "mail", "PARTITION", "acme:1"])?;
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(node.state("f1")?, "queued");
        Ok(Some(()))
    })
}

#[test]
fn an_http_claim_that_waits_takes_nothing_once_its_login_ended() -> TestResult {
    lasting(|lasts| {
        let node = Node::start("login-http")?;
        let ends = worker(&node, lasts)?;
        let began = Instant::now();
        let left = until(ends)?;
        let answer = node.run(Some(("w1", "s3cret")), &claim())?;
        let took = began.elapsed();
        // Its login ended before the claim began to wait.
        if answer["error"]["code"] == "noperm" || answer["refused"] == 401 {
            assert!(took >= left, "{answer} after {took:?} of {left:?}");
            return Ok(None);
        }
        assert_eq!(answer, json!({ "status": "ok", "value": [] }));
        assert!(took < left.saturating_add(LATE), "{took:?} of {left:?}");
        node.admin(&["FLOW.CREATE", "f1", "TYPE", "mail", "PARTITION", "acme:1"])?;
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(node.state("f1")?, "queued");
        Ok(Some(()))
    })
}
