//! `POST /v1/commands` (ADR-038), in `ferricstore-http`'s order: the
//! method, where the request came from, room for one more batch, who it
//! runs as, its body, and then the batch itself, checked whole before any
//! of it runs.

use std::net::IpAddr;

use hyper::body::Incoming;
use hyper::header::{AUTHORIZATION, CONTENT_TYPE, HOST, HeaderName, ORIGIN};
use hyper::{Method, Request};
use tokio::time::Instant;

use crate::error::Refusal;
use crate::middleware::origin;
use crate::request::{self, Wire};
use crate::response::{self, Reply};

use super::body::{self, Unread};
use super::{Shared, batch};

/// The value of header `name`, when the request carries it.
pub(super) fn header<'a>(request: &'a Request<Incoming>, name: &HeaderName) -> Option<&'a [u8]> {
    request
        .headers()
        .get(name)
        .map(hyper::http::HeaderValue::as_bytes)
}

/// The form a request's answer goes out in: its own.
pub(super) fn wire(request: &Request<Incoming>) -> Wire {
    Wire::of(header(request, &CONTENT_TYPE))
}

/// Runs the request's batch.
async fn run(
    shared: &Shared,
    peer: IpAddr,
    wire: Wire,
    request: Request<Incoming>,
) -> Result<Reply, Refusal> {
    if request.method() != Method::POST {
        return Err(Refusal::MethodNotAllowed { allow: "POST" });
    }
    let (page, host) = (header(&request, &ORIGIN), header(&request, &HOST));
    let allowed = &shared.settings.allowed_hosts;
    if let Some(message) = origin::turns_away(page, host, shared.secure, allowed) {
        return Err(Refusal::Forbidden { message });
    }
    let Ok(_running) = shared.in_flight.try_acquire() else {
        return Err(Refusal::ServerOverloaded);
    };
    let turned_away = || {
        let auth_required = || shared.node.service.session().auth_pending();
        let rules = shared.settings.clients;
        rules.turns_away(shared.secure, peer, auth_required)
    };
    let deadline = Instant::now()
        .checked_add(shared.settings.request_timeout)
        .ok_or(Refusal::Internal)?;
    // A sign-in waits for the password threads: within the request's
    // time, or the node cannot check the password now.
    let credentials = header(&request, &AUTHORIZATION);
    let admitted = shared.gate.admit_unless(turned_away, peer, credentials);
    let session = match tokio::time::timeout_at(deadline, admitted).await {
        Ok(admitted) => admitted?,
        Err(_) => return Err(Refusal::AuthenticationUnavailable),
    };
    let max = shared.settings.max_body_bytes;
    let body = match body::read(request.into_body(), max, deadline).await {
        Ok(body) => body,
        Err(Unread::TooLarge) => return Err(Refusal::BodyTooLarge),
        Err(Unread::Late) => return Err(Refusal::RequestTimeout),
        Err(Unread::Broken) => {
            return Err(match wire {
                Wire::Json => Refusal::MalformedJson,
                Wire::MsgPack => Refusal::MalformedMsgPack,
            });
        }
    };
    let batch = request::read(wire, &body, shared.settings.max_batch_commands)?;
    drop(body);
    Ok(batch::run(shared, &session, batch, wire, deadline).await)
}

/// Answers a request to `/v1/commands`, in the form it came in.
pub(super) async fn answer(shared: &Shared, peer: IpAddr, request: Request<Incoming>) -> Reply {
    let wire = wire(&request);
    match run(shared, peer, wire, request).await {
        Ok(reply) => reply,
        Err(refusal) => response::refused(wire, &refusal),
    }
}
