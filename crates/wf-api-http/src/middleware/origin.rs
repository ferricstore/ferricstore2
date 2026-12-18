//! Requests from another site (ADR-038). A browser attaches Basic
//! credentials it has kept to a form another site posts, and a JSON body
//! passes as `text/plain`; it also names the posting site in `Origin`. A
//! request whose `Origin` is not its own `Host` is therefore refused. SDKs
//! and scripts send no `Origin`.
//!
//! A page of another site can also point its own name at this listener
//! (DNS rebinding): the browser then sends that name as both `Origin` and
//! `Host`, as it does for the console. Nobody but the listener's host
//! answers under an address or `localhost`, and through TLS the
//! certificate has said whose name it is; under any other name a listener
//! without TLS takes a page's request only when its settings allow the
//! name.

use std::net::{Ipv4Addr, Ipv6Addr};

#[cfg(test)]
mod tests;

/// What a request from another site is told.
const FOREIGN: &str = "ERR the request's Origin is another site than its Host";

/// What a page is told under a name a listener without TLS does not know.
const UNKNOWN: &str = "ERR this listener has no TLS and does not know the name the page was \
    opened under; open it by address or as localhost, or name it in \
    FERRICSTORE_HTTP_ALLOWED_HOSTS";

/// The host and port of an origin, `scheme://host[:port]`.
fn authority(origin: &[u8]) -> Option<&[u8]> {
    let colon = origin.iter().position(|byte| *byte == b':')?;
    let (scheme, rest) = origin.split_at_checked(colon)?;
    let host = rest.strip_prefix(b"://")?;
    let named = !scheme.is_empty() && scheme.iter().all(u8::is_ascii_alphanumeric);
    let plain = !host.is_empty()
        && !host
            .iter()
            .any(|byte| matches!(byte, b'/' | b'@' | b'?' | b'#'));
    (named && plain).then_some(host)
}

/// Whether `origin` names another site than `host`: any origin but the
/// request's own host and port. A request with no `Origin` comes from no
/// site.
fn foreign(origin: Option<&[u8]>, host: Option<&[u8]>) -> bool {
    let Some(origin) = origin else {
        return false;
    };
    match (authority(origin), host) {
        (Some(named), Some(host)) => !named.eq_ignore_ascii_case(host),
        _ => true,
    }
}

/// Whether only this listener's host answers under `host`, a request's
/// `Host`: an address, `localhost`, or one of the `allowed` names. The
/// owner of any other name can point it here.
fn known(host: &[u8], allowed: &[String]) -> bool {
    let Ok(host) = std::str::from_utf8(host) else {
        return false;
    };
    if let Some(rest) = host.strip_prefix('[') {
        return rest.split_once(']').is_some_and(|(address, port)| {
            address.parse::<Ipv6Addr>().is_ok() && (port.is_empty() || port.starts_with(':'))
        });
    }
    let name = host.rsplit_once(':').map_or(host, |(name, _port)| name);
    name.parse::<Ipv4Addr>().is_ok()
        || name.eq_ignore_ascii_case("localhost")
        || allowed.iter().any(|known| known.eq_ignore_ascii_case(name))
}

/// Why a request is turned away for the page that sent it, if it is, by a
/// listener that has TLS when `secure` and whose settings name the
/// `allowed` hosts. A request with no `Origin` comes from no page.
pub(crate) fn turns_away(
    origin: Option<&[u8]>,
    host: Option<&[u8]>,
    secure: bool,
    allowed: &[String],
) -> Option<&'static str> {
    origin?;
    if foreign(origin, host) {
        return Some(FOREIGN);
    }
    let named = secure || host.is_some_and(|host| known(host, allowed));
    (!named).then_some(UNKNOWN)
}
