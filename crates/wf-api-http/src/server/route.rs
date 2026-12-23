//! The listener's routes: `/v1/commands`, the probes `/health`, `/ready`
//! and `/leader`, which take `GET` and `HEAD` and are never refused as
//! overload, and the console's files when it is switched on. Any other
//! path is not found.

use std::net::IpAddr;

use hyper::body::Incoming;
use hyper::header::{CONNECTION, HeaderName, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};

use crate::error::Refusal;
use crate::request::Wire;
use crate::response::{self, Reply};

use super::body::Full;
use super::{Shared, commands};
use crate::console;

/// A probe's answer: `{"status": "<word>"}`, 200 when `up` and 503 when
/// not.
fn probe(request: &Request<Incoming>, up: bool, word: &str) -> Reply {
    if !matches!(*request.method(), Method::GET | Method::HEAD) {
        let refusal = Refusal::MethodNotAllowed { allow: "GET, HEAD" };
        return response::refused(Wire::Json, &refusal);
    }
    Reply {
        status: if up { 200 } else { 503 },
        headers: vec![
            ("content-type", Wire::Json.content_type().to_owned()),
            ("cache-control", "no-store".to_owned()),
        ],
        body: format!("{{\"status\":\"{word}\"}}").into_bytes(),
    }
}

/// `reply` as hyper sends it; `last` closes the connection after it.
fn sent(reply: Reply, last: bool) -> Response<Full> {
    let mut response = Response::new(Full::new(reply.body));
    *response.status_mut() =
        StatusCode::from_u16(reply.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let headers = response.headers_mut();
    for (name, value) in reply.headers {
        // The adapter's own headers: names in lower case, values in ASCII.
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(&value),
        ) {
            headers.insert(name, value);
        }
    }
    if last {
        headers.insert(CONNECTION, HeaderValue::from_static("close"));
    }
    response
}

/// Answers `request` from a client at `peer`; `last` is whether it is the
/// last one its connection serves.
pub(super) async fn answer(
    shared: &Shared,
    peer: IpAddr,
    last: bool,
    request: Request<Incoming>,
) -> Response<Full> {
    let reply = match request.uri().path() {
        "/v1/commands" => commands::answer(shared, peer, request).await,
        "/health" => probe(&request, true, "ok"),
        "/ready" => {
            let ready = (shared.node.ready)();
            probe(&request, ready, if ready { "ready" } else { "not_ready" })
        }
        "/leader" => {
            let leads = (shared.node.leads)();
            probe(&request, leads, if leads { "leader" } else { "not_leader" })
        }
        path => {
            let reads = matches!(*request.method(), Method::GET | Method::HEAD);
            let page = shared
                .settings
                .console
                .then(|| console::answer(path, reads));
            page.flatten()
                .unwrap_or_else(|| response::refused(commands::wire(&request), &Refusal::NotFound))
        }
    };
    let response = sent(reply, last);
    shared.counts.answered(response.status());
    response
}
