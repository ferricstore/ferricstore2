//! The node's settings (ADR-019): each a `FERRICSTORE_*` variable, with a
//! flag over it. Elixir's names for the same settings are read as the
//! node's, so an Elixir node's configuration carries over, and the
//! `FERRICSTORE_*` settings the node does not read are named at start.
//!
//! | Flag | Variable | Default |
//! |---|---|---|
//! | `--data-dir` | `FERRICSTORE_DATA_DIR` | required |
//! | `--host` | `FERRICSTORE_BIND_HOST` | `127.0.0.1` |
//! | `--port` | `FERRICSTORE_NATIVE_PORT` | `6388` (0 picks one) |
//! | `--advertise-host` | `FERRICSTORE_ADVERTISE_HOST` | `FERRICSTORE_NODE_NAME` (`--node-name`), `HOSTNAME`, then the bind host |
//! | `--advertise-port` | `FERRICSTORE_NATIVE_ADVERTISE_PORT` | the port listened on |
//! | `--peer-port` | `FERRICSTORE_PEER_PORT` | `7388` |
//! | `--health-port` | `FERRICSTORE_HEALTH_PORT` | off |
//! | `--shards` | `FERRICSTORE_SHARDS` | `16` |
//! | `--threads` | `FERRICSTORE_THREADS` | Tokio's |
//! | `--retention-ms` | `FERRICSTORE_RETENTION_MS` | 7 days |
//! | `--client-clock` | `FERRICSTORE_CLIENT_CLOCK` | `false` (tests and parity probes only; ADR-015) |
//! | `--stop-with-stdin` | `FERRICSTORE_STOP_WITH_STDIN` | `false`; `true` stops the node once its standard input closes, for a node an application starts as its child (`supervision::lifeline`) |
//! | `--shutdown-grace-ms` | `FERRICSTORE_SHUTDOWN_GRACE_MS` | `2000`, Elixir's `shutdown_grace_ms`: how long a node sent `SIGTERM` or `SIGINT` waits for its clients to go (ADR-033) |
//! | `--max-new-backlog`, `--max-backlog` | `FERRICSTORE_MAX_NEW_BACKLOG`, `FERRICSTORE_MAX_BACKLOG` | ADR-017 |
//! | `--max-connections` | `FERRICSTORE_MAX_CONNECTIONS` | `10000` (Elixir's `maxclients`) |
//! | `--frame-timeout-ms`, `--idle-timeout-ms`, `--send-timeout-ms` | `FERRICSTORE_NATIVE_FRAME_ASSEMBLY_TIMEOUT_MS`, `FERRICSTORE_NATIVE_IDLE_TIMEOUT_MS`, `FERRICSTORE_NATIVE_SEND_TIMEOUT_MS` | `15000`, `90000`, `15000` |
//! | `--max-response-bytes`, `--max-outbound-bytes` | `FERRICSTORE_NATIVE_MAX_RESPONSE_BYTES`, `FERRICSTORE_NATIVE_MAX_OUTBOUND_BYTES_PER_CONNECTION` | 64 MiB, 128 MiB |
//! | `--max-node-inbound-bytes`, `--max-node-outbound-bytes` | `FERRICSTORE_NATIVE_MAX_GLOBAL_INBOUND_BUFFER_BYTES`, `FERRICSTORE_NATIVE_MAX_GLOBAL_OUTBOUND_BYTES` | 256 MiB, 512 MiB |
//! | `--tls-port`, `--tls-cert-file`, `--tls-key-file` | `FERRICSTORE_NATIVE_TLS_PORT`, `FERRICSTORE_NATIVE_TLS_CERT_FILE`, `FERRICSTORE_NATIVE_TLS_KEY_FILE` | off; all three or none (ADR-028) |
//! | `--tls-ca-cert-file`, `--advertise-tls-port`, `--require-tls` | `FERRICSTORE_NATIVE_TLS_CA_CERT_FILE`, `FERRICSTORE_NATIVE_ADVERTISE_TLS_PORT`, `FERRICSTORE_REQUIRE_TLS` | no client certificates, the TLS port bound, `false` |
//! | `--protected-mode`, `--acl-auto-save` | `FERRICSTORE_PROTECTED_MODE`, `FERRICSTORE_ACL_AUTO_SAVE` | `false`, `false` (ADR-030) |
//! | `--log-level` | `FERRICSTORE_LOG_LEVEL` | `info`; Elixir's `debug`, `notice`, `warning`, `error` (ADR-031) |
//! | `--max-in-flight`, `--max-in-flight-bytes` | `FERRICSTORE_NATIVE_MAX_INFLIGHT_PER_CONNECTION`, `FERRICSTORE_NATIVE_MAX_QUEUED_REQUEST_BYTES_PER_CONNECTION` | `4096`, 64 MiB |
//! | `--discovery` | `FERRICSTORE_DISCOVERY` | `none`; `static`, `dns` (see `configuration`) |
//! | `--cluster-nodes` | `FERRICSTORE_CLUSTER_NODES` | for `static` |
//! | `--node-id` | `FERRICSTORE_NODE_ID` | from the advertised host |
//! | `--cluster-role` | `FERRICSTORE_CLUSTER_ROLE` | `voter`; `replica` takes every entry and answers reads but never votes (ADR-020) |
//! | `--dns-name`, `--cluster-size` | `FERRICSTORE_DNS_NAME`, `FERRICSTORE_CLUSTER_SIZE` | for `dns` |
//! | `--snapshot-every`, `--keep-logs` | `FERRICSTORE_SNAPSHOT_EVERY`, `FERRICSTORE_KEEP_LOGS` | `100000`, `1000` |
//!
//! Elixir's names for the same settings are read too:
//! `FERRICSTORE_SHARD_COUNT`, `FERRICSTORE_MAXCLIENTS` and
//! `FERRICSTORE_NATIVE_ADVERTISE_HOST`. The `FERRICSTORE_*` settings the node
//! does not read are named on standard error at start.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use wf_api_tcp::session::{Connections, InFlight};

use crate::supervision::log::Level;

/// Each flag and the setting it sets.
pub const FLAGS: [(&str, &str); 43] = [
    ("--data-dir", "FERRICSTORE_DATA_DIR"),
    ("--host", "FERRICSTORE_BIND_HOST"),
    ("--port", "FERRICSTORE_NATIVE_PORT"),
    ("--advertise-host", "FERRICSTORE_ADVERTISE_HOST"),
    ("--advertise-port", "FERRICSTORE_NATIVE_ADVERTISE_PORT"),
    ("--peer-port", "FERRICSTORE_PEER_PORT"),
    ("--health-port", "FERRICSTORE_HEALTH_PORT"),
    ("--shards", "FERRICSTORE_SHARDS"),
    ("--threads", "FERRICSTORE_THREADS"),
    ("--retention-ms", "FERRICSTORE_RETENTION_MS"),
    ("--client-clock", "FERRICSTORE_CLIENT_CLOCK"),
    ("--stop-with-stdin", "FERRICSTORE_STOP_WITH_STDIN"),
    ("--shutdown-grace-ms", "FERRICSTORE_SHUTDOWN_GRACE_MS"),
    ("--max-new-backlog", "FERRICSTORE_MAX_NEW_BACKLOG"),
    ("--max-backlog", "FERRICSTORE_MAX_BACKLOG"),
    ("--max-connections", "FERRICSTORE_MAX_CONNECTIONS"),
    ("--discovery", "FERRICSTORE_DISCOVERY"),
    ("--cluster-nodes", "FERRICSTORE_CLUSTER_NODES"),
    ("--node-id", "FERRICSTORE_NODE_ID"),
    ("--cluster-role", "FERRICSTORE_CLUSTER_ROLE"),
    ("--dns-name", "FERRICSTORE_DNS_NAME"),
    ("--cluster-size", "FERRICSTORE_CLUSTER_SIZE"),
    ("--snapshot-every", "FERRICSTORE_SNAPSHOT_EVERY"),
    ("--keep-logs", "FERRICSTORE_KEEP_LOGS"),
    ("--node-name", "FERRICSTORE_NODE_NAME"),
    (
        "--frame-timeout-ms",
        "FERRICSTORE_NATIVE_FRAME_ASSEMBLY_TIMEOUT_MS",
    ),
    ("--idle-timeout-ms", "FERRICSTORE_NATIVE_IDLE_TIMEOUT_MS"),
    ("--send-timeout-ms", "FERRICSTORE_NATIVE_SEND_TIMEOUT_MS"),
    (
        "--max-response-bytes",
        "FERRICSTORE_NATIVE_MAX_RESPONSE_BYTES",
    ),
    (
        "--max-outbound-bytes",
        "FERRICSTORE_NATIVE_MAX_OUTBOUND_BYTES_PER_CONNECTION",
    ),
    (
        "--max-node-inbound-bytes",
        "FERRICSTORE_NATIVE_MAX_GLOBAL_INBOUND_BUFFER_BYTES",
    ),
    (
        "--max-node-outbound-bytes",
        "FERRICSTORE_NATIVE_MAX_GLOBAL_OUTBOUND_BYTES",
    ),
    (
        "--max-in-flight",
        "FERRICSTORE_NATIVE_MAX_INFLIGHT_PER_CONNECTION",
    ),
    (
        "--max-in-flight-bytes",
        "FERRICSTORE_NATIVE_MAX_QUEUED_REQUEST_BYTES_PER_CONNECTION",
    ),
    ("--tls-port", "FERRICSTORE_NATIVE_TLS_PORT"),
    ("--tls-cert-file", "FERRICSTORE_NATIVE_TLS_CERT_FILE"),
    ("--tls-key-file", "FERRICSTORE_NATIVE_TLS_KEY_FILE"),
    ("--tls-ca-cert-file", "FERRICSTORE_NATIVE_TLS_CA_CERT_FILE"),
    (
        "--advertise-tls-port",
        "FERRICSTORE_NATIVE_ADVERTISE_TLS_PORT",
    ),
    ("--require-tls", "FERRICSTORE_REQUIRE_TLS"),
    ("--protected-mode", "FERRICSTORE_PROTECTED_MODE"),
    ("--acl-auto-save", "FERRICSTORE_ACL_AUTO_SAVE"),
    ("--log-level", "FERRICSTORE_LOG_LEVEL"),
];

/// Elixir's names for settings the node has under its own, each with the
/// node's name.
const ELIXIR_NAMES: [(&str, &str); 3] = [
    ("FERRICSTORE_SHARD_COUNT", "FERRICSTORE_SHARDS"),
    ("FERRICSTORE_MAXCLIENTS", "FERRICSTORE_MAX_CONNECTIONS"),
    (
        "FERRICSTORE_NATIVE_ADVERTISE_HOST",
        "FERRICSTORE_ADVERTISE_HOST",
    ),
];

/// `settings` with Elixir's names read as the node's.
///
/// # Errors
/// Both names of one setting given, with different values.
pub fn read(mut settings: BTreeMap<String, String>) -> Result<BTreeMap<String, String>, String> {
    for (elixir, node) in ELIXIR_NAMES {
        let Some(value) = settings.remove(elixir) else {
            continue;
        };
        match settings.get(node) {
            Some(held) if *held != value => {
                return Err(format!(
                    "{elixir} ({value}) and {node} ({held}) name one setting; give one"
                ));
            }
            _ => {
                settings.insert(node.to_owned(), value);
            }
        }
    }
    Ok(settings)
}

/// A `true` or `false` setting; `false` when absent.
///
/// # Errors
/// Any other value, naming `flag`.
pub fn boolean(value: Option<&str>, flag: &str) -> Result<bool, String> {
    match value {
        None | Some("false") => Ok(false),
        Some("true") => Ok(true),
        Some(other) => Err(format!("{flag} needs true or false, not {other}")),
    }
}

/// The `FERRICSTORE_*` settings among `settings` the node does not read.
#[must_use]
pub fn ignored(settings: &BTreeMap<String, String>) -> Vec<String> {
    settings
        .keys()
        .filter(|name| name.starts_with("FERRICSTORE_"))
        .filter(|name| !FLAGS.iter().any(|(_, known)| known == name))
        .cloned()
        .collect()
}

/// The client port clients are told: `FERRICSTORE_NATIVE_ADVERTISE_PORT`,
/// else `listening`, the port the node listens on.
///
/// # Errors
/// An advertised port that is not a port number.
pub fn advertised_port(settings: &BTreeMap<String, String>, listening: u16) -> Result<u16, String> {
    const NAME: &str = "FERRICSTORE_NATIVE_ADVERTISE_PORT";
    settings.get(NAME).map_or(Ok(listening), |value| {
        value
            .trim()
            .parse()
            .map_err(|_| format!("{NAME} needs a port number, not {value:?}"))
    })
}

/// The connection limits the settings give, under Elixir's names, with
/// Elixir's defaults.
///
/// # Errors
/// A limit that is not a positive number.
pub fn connections(settings: &BTreeMap<String, String>) -> Result<(Connections, InFlight), String> {
    let defaults = Connections::default();
    let millis = |name: &str, default: Duration| {
        positive::<u64>(settings, name).map(|ms| ms.map_or(default, Duration::from_millis))
    };
    let bytes = |name: &str, default: u64| positive(settings, name).map(|n| n.unwrap_or(default));
    let size = |name: &str, default: u32| positive(settings, name).map(|n| n.unwrap_or(default));
    let guards = Connections {
        max: size("FERRICSTORE_MAX_CONNECTIONS", defaults.max)?,
        frame_timeout: millis(
            "FERRICSTORE_NATIVE_FRAME_ASSEMBLY_TIMEOUT_MS",
            defaults.frame_timeout,
        )?,
        idle_timeout: millis("FERRICSTORE_NATIVE_IDLE_TIMEOUT_MS", defaults.idle_timeout)?,
        send_timeout: millis("FERRICSTORE_NATIVE_SEND_TIMEOUT_MS", defaults.send_timeout)?,
        max_response_bytes: size(
            "FERRICSTORE_NATIVE_MAX_RESPONSE_BYTES",
            defaults.max_response_bytes,
        )?,
        max_outbound_bytes: bytes(
            "FERRICSTORE_NATIVE_MAX_OUTBOUND_BYTES_PER_CONNECTION",
            defaults.max_outbound_bytes,
        )?,
        node_inbound_bytes: size(
            "FERRICSTORE_NATIVE_MAX_GLOBAL_INBOUND_BUFFER_BYTES",
            defaults.node_inbound_bytes,
        )?,
        node_outbound_bytes: bytes(
            "FERRICSTORE_NATIVE_MAX_GLOBAL_OUTBOUND_BYTES",
            defaults.node_outbound_bytes,
        )?,
    };
    let in_flight = InFlight::default();
    let in_flight = InFlight {
        requests: size(
            "FERRICSTORE_NATIVE_MAX_INFLIGHT_PER_CONNECTION",
            in_flight.requests,
        )?,
        bytes: size(
            "FERRICSTORE_NATIVE_MAX_QUEUED_REQUEST_BYTES_PER_CONNECTION",
            in_flight.bytes,
        )?,
    };
    Ok((guards, in_flight))
}

/// Protected mode and saving the users after each change (ADR-030).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AccessSettings {
    /// Clients on other hosts turned away while no user has a password.
    pub protected_mode: bool,
    /// Every change to the users writes `acl.conf`.
    pub acl_auto_save: bool,
}

/// The access switches under Elixir's names, both off unless asked for
/// (protected mode is on in Elixir; off here by the user's choice).
///
/// # Errors
/// A switch that is not one.
pub fn access(settings: &BTreeMap<String, String>) -> Result<AccessSettings, String> {
    Ok(AccessSettings {
        protected_mode: switch(settings, "FERRICSTORE_PROTECTED_MODE", false)?,
        acl_auto_save: switch(settings, "FERRICSTORE_ACL_AUTO_SAVE", false)?,
    })
}

/// Whether the node stops once its standard input closes
/// (`supervision::lifeline`), a switch like the others, off unless given.
///
/// # Errors
/// A switch that is not one.
pub fn stop_with_stdin(settings: &BTreeMap<String, String>) -> Result<bool, String> {
    switch(settings, "FERRICSTORE_STOP_WITH_STDIN", false)
}

/// The log's level (ADR-031), `info` unless given.
///
/// # Errors
/// A level Elixir does not name.
pub fn log_level(settings: &BTreeMap<String, String>) -> Result<Level, String> {
    settings
        .get("FERRICSTORE_LOG_LEVEL")
        .filter(|value| !value.trim().is_empty())
        .map_or(Ok(Level::Info), |value| Level::parse(value))
}

/// The switch `name` under Elixir's spellings (`1`, `true`, `yes`, `y`,
/// `on`; `0`, `false`, `no`, `n`, `off`; any case), `default` when not
/// given.
fn switch(settings: &BTreeMap<String, String>, name: &str, default: bool) -> Result<bool, String> {
    let Some(value) = settings
        .get(name)
        .map(|value| value.trim().to_ascii_lowercase())
        .filter(|value| !value.is_empty())
    else {
        return Ok(default);
    };
    match value.as_str() {
        "1" | "true" | "yes" | "y" | "on" => Ok(true),
        "0" | "false" | "no" | "n" | "off" => Ok(false),
        _ => Err(format!(
            "{name} must be a boolean: true/false, 1/0, yes/no, or on/off"
        )),
    }
}

/// The TLS listener's settings (ADR-028).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TlsSettings {
    /// The port the TLS listener binds.
    pub port: u16,
    /// The PEM certificate chain.
    pub cert: PathBuf,
    /// The PEM private key.
    pub key: PathBuf,
    /// The PEM CA whose certificates clients must hold; none asks none.
    pub ca: Option<PathBuf>,
    /// The TLS port clients are told, when not the one bound.
    pub advertise_port: Option<u16>,
    /// Whether the plain port refuses every connection.
    pub required: bool,
}

/// The TLS listener the settings ask for, under Elixir's names; `None`
/// for none.
///
/// # Errors
/// TLS asked for in part (a port without a certificate and key, files
/// without a port, TLS required without a TLS port), or a malformed
/// value: a node does not fall back to plaintext unasked.
pub fn tls(settings: &BTreeMap<String, String>) -> Result<Option<TlsSettings>, String> {
    const PORT: &str = "FERRICSTORE_NATIVE_TLS_PORT";
    const CERT: &str = "FERRICSTORE_NATIVE_TLS_CERT_FILE";
    const KEY: &str = "FERRICSTORE_NATIVE_TLS_KEY_FILE";
    const CA: &str = "FERRICSTORE_NATIVE_TLS_CA_CERT_FILE";
    const ADVERTISE: &str = "FERRICSTORE_NATIVE_ADVERTISE_TLS_PORT";
    const REQUIRE: &str = "FERRICSTORE_REQUIRE_TLS";
    let text = |name: &str| {
        settings
            .get(name)
            .filter(|value| !value.trim().is_empty())
            .cloned()
    };
    let required = switch(settings, REQUIRE, false)?;
    let Some(port) = positive::<u16>(settings, PORT)? else {
        if let Some(name) = [CERT, KEY, CA, ADVERTISE]
            .into_iter()
            .find(|name| text(name).is_some())
        {
            return Err(format!("{name} needs {PORT}"));
        }
        if required {
            return Err(format!("{REQUIRE} needs {PORT}"));
        }
        return Ok(None);
    };
    let (Some(cert), Some(key)) = (text(CERT), text(KEY)) else {
        return Err(format!("{PORT} needs {CERT} and {KEY}"));
    };
    Ok(Some(TlsSettings {
        port,
        cert: PathBuf::from(cert),
        key: PathBuf::from(key),
        ca: text(CA).map(PathBuf::from),
        advertise_port: positive(settings, ADVERTISE)?,
        required,
    }))
}

/// The setting `name`, a number above zero, if given.
fn positive<T: FromStr + PartialOrd + Default>(
    settings: &BTreeMap<String, String>,
    name: &str,
) -> Result<Option<T>, String> {
    settings
        .get(name)
        .map(|value| {
            value
                .trim()
                .parse::<T>()
                .ok()
                .filter(|number| *number > T::default())
                .ok_or_else(|| format!("{name} needs a positive number, not {value:?}"))
        })
        .transpose()
}

mod report;

pub use report::report_ignored;

#[cfg(test)]
mod tests;
