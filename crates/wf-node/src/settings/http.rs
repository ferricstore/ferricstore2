//! The HTTP listener's settings (ADR-038), `ferricstore-http`'s names where
//! it has one.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use wf_api_http::server::{Keep, Settings};

use super::{number, positive, switch};

#[cfg(test)]
mod tests;

/// The HTTP listener's settings (ADR-038).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpSettings {
    /// The host the listener binds.
    pub host: String,
    /// The port it binds; 0 picks one.
    pub port: u16,
    /// The PEM certificate chain and private key, when it serves TLS.
    pub tls: Option<(PathBuf, PathBuf)>,
    /// What it takes and how long it waits. What the node's other
    /// settings decide (the largest answer, which clients are turned
    /// away) is left at its default here.
    pub limits: Settings,
}

/// The HTTP listener the settings ask for; `None` for none, the settings
/// of a listener that is off unread.
///
/// # Errors
/// A value that is not what its name asks for, or TLS asked for in part:
/// a node does not fall back to plaintext unasked.
pub fn http(settings: &BTreeMap<String, String>) -> Result<Option<HttpSettings>, String> {
    if !switch(settings, "FERRICSTORE_HTTP_ENABLED", false)? {
        return Ok(None);
    }
    let host = settings
        .get("FERRICSTORE_HTTP_BIND")
        .filter(|value| !value.trim().is_empty())
        .map_or_else(|| "127.0.0.1".to_owned(), |value| value.trim().to_owned());
    Ok(Some(HttpSettings {
        host,
        port: number(settings, "FERRICSTORE_HTTP_PORT")?.unwrap_or(8080),
        tls: tls(settings)?,
        limits: limits(settings)?,
    }))
}

/// The certificate and key, when TLS is switched on.
fn tls(settings: &BTreeMap<String, String>) -> Result<Option<(PathBuf, PathBuf)>, String> {
    const ENABLED: &str = "FERRICSTORE_HTTP_TLS_ENABLED";
    const CERT: &str = "FERRICSTORE_HTTP_TLS_CERT_FILE";
    const KEY: &str = "FERRICSTORE_HTTP_TLS_KEY_FILE";
    let file = |name: &str| {
        settings
            .get(name)
            .filter(|value| !value.trim().is_empty())
            .map(PathBuf::from)
    };
    let named = settings
        .get(ENABLED)
        .is_some_and(|value| !value.trim().is_empty());
    if !switch(settings, ENABLED, false)? {
        // Switched off by name, plaintext was asked for; files with no
        // switch at all were meant to be used.
        return match [CERT, KEY].into_iter().find(|name| file(name).is_some()) {
            Some(name) if !named => Err(format!("{name} needs {ENABLED}")),
            _ => Ok(None),
        };
    }
    match (file(CERT), file(KEY)) {
        (Some(cert), Some(key)) => Ok(Some((cert, key))),
        _ => Err(format!("{ENABLED} needs {CERT} and {KEY}")),
    }
}

/// The host names a page may reach a listener without TLS under, between
/// commas (`wf_api_http`'s `middleware::origin`).
///
/// # Errors
/// An entry that is more than a host's name: no request's host is it, so
/// it would allow nothing.
fn allowed_hosts(settings: &BTreeMap<String, String>) -> Result<Vec<String>, String> {
    const NAME: &str = "FERRICSTORE_HTTP_ALLOWED_HOSTS";
    let named = |name: &str| {
        name.bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_'))
    };
    let Some(value) = settings.get(NAME) else {
        return Ok(Vec::new());
    };
    value
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(|name| {
            if named(name) {
                Ok(name.to_owned())
            } else {
                Err(format!(
                    "{NAME} takes host names between commas, each with no port, scheme or \
                     pattern, not {name:?}"
                ))
            }
        })
        .collect()
}

/// What the listener takes and how long it waits, `ferricstore-http`'s
/// defaults unless given.
fn limits(settings: &BTreeMap<String, String>) -> Result<Settings, String> {
    let defaults = Settings::default();
    let millis = |name: &str, default: Duration| {
        positive::<u64>(settings, name).map(|ms| ms.map_or(default, Duration::from_millis))
    };
    let count = |name: &str, default: u32| positive(settings, name).map(|n| n.unwrap_or(default));
    let size = |name: &str, default: usize| positive(settings, name).map(|n| n.unwrap_or(default));
    let kept = Keep {
        ttl: Duration::from_secs(300),
        max_entries: 10_000,
    };
    let sessions = if switch(settings, "FERRICSTORE_HTTP_AUTH_CACHE_ENABLED", true)? {
        Some(Keep {
            ttl: millis("FERRICSTORE_HTTP_AUTH_CACHE_TTL_MS", kept.ttl)?,
            max_entries: size("FERRICSTORE_HTTP_AUTH_CACHE_MAX_ENTRIES", kept.max_entries)?,
        })
    } else {
        None
    };
    Ok(Settings {
        max_body_bytes: size("FERRICSTORE_HTTP_MAX_BODY_BYTES", defaults.max_body_bytes)?,
        max_batch_commands: size(
            "FERRICSTORE_HTTP_MAX_BATCH_COMMANDS",
            defaults.max_batch_commands,
        )?,
        request_timeout: millis(
            "FERRICSTORE_HTTP_REQUEST_TIMEOUT_MS",
            defaults.request_timeout,
        )?,
        max_connections: count("FERRICSTORE_HTTP_MAX_CONNECTIONS", defaults.max_connections)?,
        max_in_flight: count(
            "FERRICSTORE_HTTP_MAX_IN_FLIGHT_REQUESTS",
            defaults.max_in_flight,
        )?,
        idle_timeout: millis("FERRICSTORE_HTTP_IDLE_TIMEOUT_MS", defaults.idle_timeout)?,
        header_timeout: millis(
            "FERRICSTORE_HTTP_HEADER_TIMEOUT_MS",
            defaults.header_timeout,
        )?,
        max_keepalive_requests: count(
            "FERRICSTORE_HTTP_MAX_KEEPALIVE_REQUESTS",
            defaults.max_keepalive_requests,
        )?,
        sessions,
        console: switch(settings, "FERRICSTORE_HTTP_CONSOLE_ENABLED", false)?,
        allowed_hosts: allowed_hosts(settings)?,
        ..defaults
    })
}
