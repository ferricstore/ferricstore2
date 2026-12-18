//! Requests from another site (ADR-038). A browser attaches Basic
//! credentials it has kept to a form another site posts, and a JSON body
//! passes as `text/plain`; it also names the posting site in `Origin`. A
//! request whose `Origin` is not its own `Host` is therefore refused. SDKs
//! and scripts send no `Origin`.

#[cfg(test)]
mod tests;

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
pub(crate) fn foreign(origin: Option<&[u8]>, host: Option<&[u8]>) -> bool {
    let Some(origin) = origin else {
        return false;
    };
    match (authority(origin), host) {
        (Some(named), Some(host)) => !named.eq_ignore_ascii_case(host),
        _ => true,
    }
}
