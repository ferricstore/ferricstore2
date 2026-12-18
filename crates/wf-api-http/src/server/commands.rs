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

/// What a request from another site is told.
const FOREIGN: &str = "ERR the request's Origin is another site than its Host";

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
    if origin::foreign(header(&request, &ORIGIN), header(&request, &HOST)) {
        return Err(Refusal::Forbidden { message: FOREIGN });
    }
    let Ok(_running) = shared.in_flight.try_acquire() else {
        return Err(Refusal::ServerOverloaded);
    };
    let auth_required = || shared.node.service.session().auth_pending();
    let rules = shared.settings.clients;
    if let Some(message) = rules.turns_away(shared.secure, peer, auth_required) {
        return Err(Refusal::Forbidden { message });
    }
    let deadline = Instant::now()
        .checked_add(shared.settings.request_timeout)
        .ok_or(Refusal::Internal)?;
    let session = shared
        .gate
        .admit(peer, header(&request, &AUTHORIZATION))
        .await?;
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
