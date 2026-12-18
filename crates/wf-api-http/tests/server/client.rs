//! A blocking HTTP/1.1 client on a raw stream: it writes the bytes a test
//! gives it and reads one answer at a time.

use std::fmt::Write as _;
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use super::TestResult;

/// "default:", the user every node has, with no password.
pub(crate) const DEFAULT: &str = "Basic ZGVmYXVsdDo=";
/// "alice:secret" and "alice:wrong".
pub(crate) const ALICE: &str = "Basic YWxpY2U6c2VjcmV0";
pub(crate) const WRONG: &str = "Basic YWxpY2U6d3Jvbmc=";

pub(crate) const JSON: &str = "application/json";
pub(crate) const MSGPACK: &str = "application/vnd.ferricstore.commands+msgpack";

/// An answer: its status, headers (names in lower case) and body.
#[derive(Debug)]
pub(crate) struct Answer {
    pub(crate) status: u16,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Vec<u8>,
}

impl Answer {
    /// The value of header `name`, when it was sent once.
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        let mut values = self.headers.iter().filter(|(header, _)| header == name);
        let (_, value) = values.next()?;
        values.next().is_none().then_some(value.as_str())
    }

    /// The body as text.
    pub(crate) fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    /// The body as JSON.
    pub(crate) fn json(&self) -> TestResult<serde_json::Value> {
        Ok(serde_json::from_slice(&self.body)?)
    }
}

/// A client on one connection.
pub(crate) struct Client<S = TcpStream> {
    stream: S,
    /// Bytes read past the last answer.
    read: Vec<u8>,
}

impl Client {
    /// Connects to `address`; a read or a write waits at most five seconds.
    pub(crate) fn connect(address: SocketAddr) -> TestResult<Self> {
        let stream = TcpStream::connect(address)?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        stream.set_write_timeout(Some(Duration::from_secs(5)))?;
        stream.set_nodelay(true)?;
        Ok(Self::over(stream))
    }

    /// How long a read waits.
    pub(crate) fn read_timeout(&self, timeout: Duration) -> TestResult {
        Ok(self.stream.set_read_timeout(Some(timeout))?)
    }

    /// Closes the connection both ways, as a client that went away.
    pub(crate) fn hang_up(self) -> TestResult {
        Ok(self.stream.shutdown(Shutdown::Both)?)
    }

    /// Writes `bytes` for at most `limit`: how many the connection took.
    pub(crate) fn pour(&mut self, bytes: &[u8], limit: Duration) -> TestResult<usize> {
        self.stream
            .set_write_timeout(Some(Duration::from_millis(50)))?;
        let end = Instant::now().checked_add(limit).ok_or("no such time")?;
        let mut taken = 0_usize;
        while Instant::now() < end {
            let rest = bytes.get(taken..).unwrap_or_default();
            match self.stream.write(rest) {
                Ok(0) => break,
                Ok(count) => taken = taken.saturating_add(count),
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(taken)
    }
}

impl<S: Read + Write> Client<S> {
    /// A client on `stream`.
    pub(crate) fn over(stream: S) -> Self {
        Self {
            stream,
            read: Vec::new(),
        }
    }

    /// Writes `bytes` as they are.
    pub(crate) fn send(&mut self, bytes: &[u8]) -> TestResult {
        self.stream.write_all(bytes)?;
        Ok(self.stream.flush()?)
    }

    /// Reads more into the buffer: how many bytes came; none at the end.
    fn more(&mut self) -> std::io::Result<usize> {
        let mut chunk = [0_u8; 4096];
        let count = self.stream.read(&mut chunk)?;
        self.read.extend(chunk.iter().take(count));
        Ok(count)
    }

    /// Reads one answer; `bodied` is whether its body follows its head
    /// (not after `HEAD`).
    pub(crate) fn answer_to(&mut self, bodied: bool) -> TestResult<Answer> {
        let end = loop {
            if let Some(at) = self.read.windows(4).position(|four| four == b"\r\n\r\n") {
                break at;
            }
            if self.more()? == 0 {
                return Err(format!(
                    "the connection closed inside a head: {:?}",
                    String::from_utf8_lossy(&self.read)
                )
                .into());
            }
        };
        let head: Vec<u8> = self.read.drain(..end.saturating_add(4)).collect();
        let head = String::from_utf8(head)?;
        let mut lines = head.split("\r\n");
        let status_line = lines.next().ok_or("an empty head")?;
        let mut parts = status_line.splitn(3, ' ');
        if parts.next() != Some("HTTP/1.1") {
            return Err(format!("not an HTTP/1.1 answer: {status_line}").into());
        }
        let status: u16 = parts.next().ok_or("no status")?.parse()?;
        let mut headers = Vec::new();
        for line in lines.filter(|line| !line.is_empty()) {
            let (name, value) = line.split_once(':').ok_or("a header with no colon")?;
            headers.push((name.to_ascii_lowercase(), value.trim().to_owned()));
        }
        let length = headers
            .iter()
            .find(|(name, _)| name == "content-length")
            .map(|(_, value)| value.parse::<usize>())
            .transpose()?
            .unwrap_or(0);
        let wanted = if bodied { length } else { 0 };
        while self.read.len() < wanted {
            if self.more()? == 0 {
                return Err("the connection closed inside a body".into());
            }
        }
        let body = self.read.drain(..wanted).collect();
        Ok(Answer {
            status,
            headers,
            body,
        })
    }

    /// Reads one answer with its body.
    pub(crate) fn answer(&mut self) -> TestResult<Answer> {
        self.answer_to(true)
    }

    /// Sends a request with `headers`; a `Host`, unless they name one, and,
    /// with a body, its length are added.
    pub(crate) fn begin(
        &mut self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> TestResult {
        let mut head = format!("{method} {path} HTTP/1.1\r\n");
        if !headers.iter().any(|(name, _)| *name == "Host") {
            head.push_str("Host: test.local\r\n");
        }
        for (name, value) in headers {
            write!(head, "{name}: {value}\r\n")?;
        }
        if !body.is_empty() || method == "POST" {
            write!(head, "Content-Length: {}\r\n", body.len())?;
        }
        head.push_str("\r\n");
        let mut bytes = head.into_bytes();
        bytes.extend_from_slice(body);
        self.send(&bytes)
    }

    /// Sends a request and reads its answer. A server may refuse a request
    /// by its first part and close before the rest is sent, which fails the
    /// write; its answer was sent first and is still read. The write's
    /// failure is the error only when no answer came.
    pub(crate) fn request(
        &mut self,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> TestResult<Answer> {
        let sent = self.begin(method, path, headers, body);
        match (sent, self.answer_to(method != "HEAD")) {
            (_, Ok(answer)) => Ok(answer),
            (Err(unsent), Err(_)) => Err(unsent),
            (Ok(()), Err(unread)) => Err(unread),
        }
    }

    /// Posts a JSON `body` to `/v1/commands` as `default`, without reading
    /// its answer.
    pub(crate) fn begin_post(&mut self, body: &str) -> TestResult {
        let headers = [("Authorization", DEFAULT), ("Content-Type", JSON)];
        self.begin("POST", "/v1/commands", &headers, body.as_bytes())
    }

    /// Posts `body` to `/v1/commands` as `authorization`, in the form
    /// `content_type` names.
    pub(crate) fn post_as(
        &mut self,
        authorization: &str,
        content_type: &str,
        body: &[u8],
    ) -> TestResult<Answer> {
        let headers = [
            ("Authorization", authorization),
            ("Content-Type", content_type),
        ];
        self.request("POST", "/v1/commands", &headers, body)
    }

    /// Posts a JSON `body` to `/v1/commands` as `default`.
    pub(crate) fn post(&mut self, body: &str) -> TestResult<Answer> {
        self.post_as(DEFAULT, JSON, body.as_bytes())
    }

    /// Whether the server closed the connection: the next read is its end,
    /// with nothing more sent.
    pub(crate) fn closed(&mut self) -> TestResult<bool> {
        if !self.read.is_empty() {
            return Ok(false);
        }
        match self.more() {
            Ok(count) => Ok(count == 0),
            Err(error) if error.kind() == ErrorKind::ConnectionReset => Ok(true),
            Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                Ok(false)
            }
            Err(error) => Err(error.into()),
        }
    }
}
