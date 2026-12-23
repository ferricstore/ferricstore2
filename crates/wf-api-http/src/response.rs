//! Answers (ADR-038), as `ferricstore-http` sends them.
//!
//! A batch answers 200 with one result per command, in order, in the
//! envelope it came in: `{"status": "ok", "value": ...}`, or `{"status":
//! "error", "error": {...}}` for a command that failed, the rest of the
//! batch untouched. The `ferricstore-json-v1` envelope marks every binary
//! and map of a value; the plain one writes binaries as strings, so a
//! value that is not UTF-8 answers `binary_reply` in its place: the batch
//! has run, and a failed response would invite a retry of all of it.
//! `MessagePack` carries values as they are. A reply that would take the
//! body past the response limit answers an error in its place too. Keys
//! go out in order, as Jason and Msgpax write Elixir's maps.
//!
//! A request refused whole answers its status with `{"error": {"code":
//! ...}}` in the request's wire form.

mod failure;
#[cfg(test)]
mod tests;

use wf_application::commands::flow::{Term, term};
use wf_application::commands::gateway::failure::Failure;

use crate::codec::{json, msgpack};
use crate::error::Refusal;
use crate::request::{Encoding, Wire};

/// An answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reply {
    /// The HTTP status.
    pub status: u16,
    /// The headers, the content type first.
    pub headers: Vec<(&'static str, String)>,
    /// The body.
    pub body: Vec<u8>,
}

/// Appends `value` in `wire`'s plain form; `None` when it cannot carry it.
fn plain(wire: Wire, out: &mut Vec<u8>, value: &Term) -> Option<()> {
    match wire {
        Wire::Json => json::plain(out, value),
        Wire::MsgPack => msgpack::write(out, value),
    }
}

/// The answer to a request refused whole.
#[must_use]
pub fn refused(wire: Wire, refusal: &Refusal) -> Reply {
    let mut body = Vec::new();
    // A refusal's body is text and small: both forms carry it.
    let _written = plain(wire, &mut body, &refusal.body());
    let mut headers = vec![("content-type", wire.content_type().to_owned())];
    headers.extend(refusal.headers());
    Reply {
        status: refusal.status(),
        headers,
        body,
    }
}

/// The error a reply past the response limit answers in its place.
fn too_large() -> Term {
    term::map(vec![
        ("code", Term::text("bad_request")),
        (
            "message",
            Term::text("ERR reply exceeds the response limit"),
        ),
        ("retryable", Term::Bool(false)),
        ("safe_to_retry", Term::Bool(false)),
    ])
}

/// The error a value the plain JSON envelope cannot carry answers in its
/// place, as `ferricstore-http` names it.
fn binary_reply() -> Term {
    term::map(vec![
        ("code", Term::text("binary_reply")),
        (
            "message",
            Term::text(
                "ERR reply is not valid UTF-8; use the ferricstore-json-v1 or \
                 ferricstore-msgpack-v1 encoding",
            ),
        ),
        ("retryable", Term::Bool(false)),
        ("safe_to_retry", Term::Bool(false)),
    ])
}

/// A batch's answer, built as its commands answer.
#[derive(Debug)]
pub struct Results {
    wire: Wire,
    encoding: Encoding,
    out: Vec<u8>,
    max_bytes: usize,
    count: usize,
    pushed: usize,
    /// Whether a length did not fit the wire form.
    broken: bool,
}

impl Results {
    /// The answer to `count` commands that came in `encoding` over `wire`,
    /// of at most `max_bytes` of replies.
    #[must_use]
    pub fn new(wire: Wire, encoding: Encoding, count: usize, max_bytes: usize) -> Self {
        let reserve = count
            .min(4_096)
            .saturating_mul(64)
            .min(max_bytes.saturating_add(64));
        let mut out = Vec::with_capacity(reserve);
        let broken = match wire {
            Wire::Json => {
                out.push(b'{');
                if let Some(name) = encoding.name() {
                    out.extend_from_slice(b"\"encoding\":\"");
                    out.extend_from_slice(name.as_bytes());
                    out.extend_from_slice(b"\",");
                }
                out.extend_from_slice(b"\"results\":[");
                false
            }
            Wire::MsgPack => Self::head(&mut out, encoding, count).is_none(),
        };
        Self {
            wire,
            encoding,
            out,
            max_bytes,
            count,
            pushed: 0,
            broken,
        }
    }

    /// The `MessagePack` envelope up to its results.
    fn head(out: &mut Vec<u8>, encoding: Encoding, count: usize) -> Option<()> {
        msgpack::map_head(out, if encoding.name().is_some() { 2 } else { 1 })?;
        if let Some(name) = encoding.name() {
            msgpack::text(out, "encoding")?;
            msgpack::text(out, name)?;
        }
        msgpack::text(out, "results")?;
        msgpack::list_head(out, count)
    }

    /// Appends a result that answered `value`.
    fn ok(&mut self, value: &Term) -> Option<()> {
        match self.wire {
            Wire::Json => {
                self.out.extend_from_slice(b"{\"status\":\"ok\",\"value\":");
                if self.encoding == Encoding::JsonV1 {
                    json::safe(&mut self.out, value);
                } else {
                    json::plain(&mut self.out, value)?;
                }
                self.out.push(b'}');
            }
            Wire::MsgPack => {
                msgpack::map_head(&mut self.out, 2)?;
                msgpack::text(&mut self.out, "status")?;
                msgpack::text(&mut self.out, "ok")?;
                msgpack::text(&mut self.out, "value")?;
                msgpack::write(&mut self.out, value)?;
            }
        }
        Some(())
    }

    /// Appends a result that failed with the error object `details`.
    fn error(&mut self, details: &Term) -> Option<()> {
        match self.wire {
            Wire::Json => {
                self.out.extend_from_slice(b"{\"error\":");
                json::plain(&mut self.out, details)?;
                self.out.extend_from_slice(b",\"status\":\"error\"}");
            }
            Wire::MsgPack => {
                msgpack::map_head(&mut self.out, 2)?;
                msgpack::text(&mut self.out, "error")?;
                msgpack::write(&mut self.out, details)?;
                msgpack::text(&mut self.out, "status")?;
                msgpack::text(&mut self.out, "error")?;
            }
        }
        Some(())
    }

    /// Appends one result, after the one before it.
    fn entry(&mut self, write: impl FnOnce(&mut Self) -> Option<()>) -> Option<()> {
        if self.wire == Wire::Json && self.pushed > 0 {
            self.out.push(b',');
        }
        write(self)
    }

    /// The next command's outcome.
    pub fn push(&mut self, outcome: Result<Term, Failure>) {
        let start = self.out.len();
        let written = match outcome {
            Ok(value) => self.entry(|results| results.ok(&value)),
            Err(failed) => self.entry(|results| results.error(&failure::normalized(&failed))),
        };
        let replaced = match written {
            // Plain JSON carries no bytes that are not text; in the other
            // forms only a length past the wire's own fails to write.
            None if self.wire == Wire::Json => Some(binary_reply()),
            None => Some(too_large()),
            Some(()) if self.out.len() > self.max_bytes => Some(too_large()),
            Some(()) => None,
        };
        if let Some(details) = replaced {
            self.out.truncate(start);
            if self.entry(|results| results.error(&details)).is_none() {
                self.broken = true;
            }
        }
        self.pushed = self.pushed.saturating_add(1);
    }

    /// The answer: 200 with the results.
    #[must_use]
    pub fn finish(mut self) -> Reply {
        if self.broken || self.pushed != self.count {
            return refused(self.wire, &Refusal::Internal);
        }
        if self.wire == Wire::Json {
            self.out.extend_from_slice(b"]}");
        }
        Reply {
            status: 200,
            headers: vec![("content-type", self.wire.content_type().to_owned())],
            body: self.out,
        }
    }
}
