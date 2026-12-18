//! The listener's limits, with `ferricstore-http`'s defaults.

#[cfg(test)]
mod tests;

use std::net::IpAddr;
use std::time::Duration;

use wf_application::authorization::attempts::{PROTECTED, protected_refuses};

use crate::middleware::sessions::Keep;

/// What a client on another host is told when the listener has no TLS and
/// TLS is required, in the native port's words.
pub(crate) const TLS_REQUIRED: &str = "ERR TLS required: plaintext connections are not permitted";

/// Which clients the listener turns away (ADR-028, ADR-030).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClientRules {
    /// Clients on other hosts are turned away when the listener has no
    /// TLS: their credentials would cross the network in the clear.
    pub require_tls: bool,
    /// Clients on other hosts are turned away while no user has a
    /// password (Elixir's protected mode).
    pub protected_mode: bool,
}

impl ClientRules {
    /// Why a client at `peer` is turned away, if it is: `secure` is
    /// whether the listener has TLS, and `auth_required` tells whether
    /// some user has a password.
    pub(crate) fn turns_away(
        self,
        secure: bool,
        peer: IpAddr,
        auth_required: impl FnOnce() -> bool,
    ) -> Option<&'static str> {
        if peer.to_canonical().is_loopback() {
            return None;
        }
        if self.require_tls && !secure {
            return Some(TLS_REQUIRED);
        }
        (self.protected_mode && protected_refuses(true, peer, auth_required())).then_some(PROTECTED)
    }
}

/// What the listener takes and how long it waits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// The largest request body, in bytes.
    pub max_body_bytes: usize,
    /// The most commands one request carries.
    pub max_batch_commands: usize,
    /// How long a request has for its body to arrive and for each of its
    /// commands to start; a waiting claim ends at it.
    pub request_timeout: Duration,
    /// Connections held at once; the listener takes the next one only
    /// when one closes.
    pub max_connections: u32,
    /// Batches running at once; one more is refused as overload.
    pub max_in_flight: u32,
    /// How long a write of an answer may wait for the client to read.
    pub idle_timeout: Duration,
    /// How long a request's head may take to arrive, and how long a
    /// connection may wait for its next request.
    pub header_timeout: Duration,
    /// Requests one connection serves before it is closed.
    pub max_keepalive_requests: u32,
    /// The signed-in sessions kept between requests; without it every
    /// request checks its password.
    pub sessions: Option<Keep>,
    /// The largest answer, in bytes of replies; a reply past it answers an
    /// error in its place.
    pub max_response_bytes: usize,
    /// Which clients are turned away.
    pub clients: ClientRules,
    /// Whether a command's `now_ms` reaches the node (ADR-015): off in
    /// production.
    pub client_clock: bool,
    /// Whether the node serves a health port, as `FERRICSTORE.CAPABILITIES`
    /// tells.
    pub health: bool,
    /// Whether the console's files are served under `/console`.
    pub console: bool,
    /// The names a page may reach a listener without TLS under, besides
    /// an address and `localhost`: the owner of any other name can point
    /// it at the listener (`middleware::origin`).
    pub allowed_hosts: Vec<String>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            max_body_bytes: 1024 * 1024,
            max_batch_commands: 1_000,
            request_timeout: Duration::from_secs(30),
            max_connections: 1_024,
            max_in_flight: 1_024,
            idle_timeout: Duration::from_secs(60),
            header_timeout: Duration::from_secs(5),
            max_keepalive_requests: 1_000,
            sessions: Some(Keep {
                ttl: Duration::from_secs(300),
                max_entries: 10_000,
            }),
            max_response_bytes: 64 * 1024 * 1024,
            clients: ClientRules::default(),
            client_clock: false,
            health: false,
            console: false,
            allowed_hosts: Vec::new(),
        }
    }
}
