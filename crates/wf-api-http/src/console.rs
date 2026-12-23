//! The console (ADR-038): a page for looking at Flows, served under
//! `/console` when the listener is told to. Its files are static and
//! built into the binary. The page signs in by itself and then calls
//! `POST /v1/commands` as that user and nothing else, so it can do what
//! that user may do and no more.
//!
//! Every answer carries the headers that keep the page to its own origin:
//! a content security policy that loads only the console's own files and
//! runs no inline script, no framing, no sniffing and no referrer.

mod assets;
#[cfg(test)]
mod tests;

use std::fmt::Write as _;
use std::sync::OnceLock;

use wf_wire::operation;

use crate::error::Refusal;
use crate::request::Wire;
use crate::response::{self, Reply};

/// The path the console is served under.
const ROOT: &str = "/console";

/// What the page may load and do: its own scripts and styles, and
/// requests to its own origin. Nothing inline, nothing from elsewhere, no
/// frame around it, and no form posted anywhere.
const POLICY: &str = "default-src 'none'; script-src 'self'; style-src 'self'; \
    connect-src 'self'; img-src 'self'; base-uri 'none'; form-action 'none'; \
    frame-ancestors 'none'";

/// The content type of the file `name`, by its ending.
fn kind(name: &str) -> Option<&'static str> {
    Some(match name.rsplit_once('.')?.1 {
        "html" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "mjs" => "text/javascript; charset=utf-8",
        "json" => "application/json; charset=utf-8",
        "svg" => "image/svg+xml",
        _ => return None,
    })
}

fn build_operations() -> String {
    let mut out = String::from("{");
    for code in 0..=u16::MAX {
        let Some(name) = operation::flow_name(code).or_else(|| operation::cluster_name(code))
        else {
            continue;
        };
        if out.len() > 1 {
            out.push(',');
        }
        // A command's name is upper-case letters, dots and underscores.
        let _written = write!(out, "\"{name}\":{code}");
    }
    out.push('}');
    out
}

/// Each typed command's opcode by its name, as a descriptor names both:
/// the page reads it rather than keeping a table of its own.
fn operations() -> &'static str {
    static OPERATIONS: OnceLock<String> = OnceLock::new();
    OPERATIONS.get_or_init(build_operations).as_str()
}

/// The file `name` as it is served.
fn served(kind: &'static str, text: &str) -> Reply {
    let mut headers = vec![
        ("content-type", kind.to_owned()),
        // A new binary's files are fetched again.
        ("cache-control", "no-cache".to_owned()),
    ];
    for (name, value) in [
        ("content-security-policy", POLICY),
        ("x-frame-options", "DENY"),
        ("x-content-type-options", "nosniff"),
        ("referrer-policy", "no-referrer"),
        ("cross-origin-opener-policy", "same-origin"),
        ("cross-origin-resource-policy", "same-origin"),
    ] {
        headers.push((name, value.to_owned()));
    }
    Reply {
        status: 200,
        headers,
        body: text.as_bytes().to_vec(),
    }
}

/// The page's own file; it is served at the console's root only.
const PAGE: &str = "console.html";

/// The file served under the console as `name`.
fn file(name: &str) -> Option<Reply> {
    match name {
        PAGE => None,
        "operations.json" => Some(served(kind(name)?, operations())),
        name => Some(served(kind(name)?, assets::file(name)?)),
    }
}

/// The answer to a request for `path`, when the console owns the path;
/// `reads` is whether its method is `GET` or `HEAD`.
pub(crate) fn answer(path: &str, reads: bool) -> Option<Reply> {
    let found = match path.strip_prefix(ROOT)? {
        "" | "/" => Some(served(kind(PAGE)?, assets::file(PAGE)?)),
        rest => file(rest.strip_prefix('/')?),
    };
    Some(match found {
        None => response::refused(Wire::Json, &Refusal::NotFound),
        Some(_) if !reads => response::refused(
            Wire::Json,
            &Refusal::MethodNotAllowed { allow: "GET, HEAD" },
        ),
        Some(reply) => reply,
    })
}
