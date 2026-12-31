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
//! | `--shards` | `FERRICSTORE_SHARDS` | on its own, a shard a host CPU, `1..=16` (`4` if unknown); a group's member `16` (ADR-018) |
//! | `--max-memory` | `FERRICSTORE_MAX_MEMORY` | `auto`: the least of the process's control group limits and the machine's memory; else bytes, or `0` not to look. Near it, new Flows are refused as busy, then more (ADR-054, ADR-057) |
//! | `--min-free-disk` | `FERRICSTORE_MIN_FREE_DISK` | `auto`: what finishing the Flows it has takes; else bytes, or `0` not to look. Below it, new Flows are refused as busy, then more (ADR-054, ADR-057) |
//! | `--threads` | `FERRICSTORE_THREADS` | Tokio's |
//! | `--retention-ms` | `FERRICSTORE_RETENTION_MS` | 7 days |
//! | `--client-clock` | `FERRICSTORE_CLIENT_CLOCK` | `false` (tests and parity probes only; ADR-015) |
//! | `--stop-with-stdin` | `FERRICSTORE_STOP_WITH_STDIN` | `false`; `true` stops the node once its standard input closes, for a node an application starts as its child (`supervision::lifeline`) |
//! | `--shutdown-grace-ms` | `FERRICSTORE_SHUTDOWN_GRACE_MS` | `2000`, Elixir's `shutdown_grace_ms`: how long a node sent `SIGTERM` or `SIGINT` waits for its clients to go (ADR-033) |
//! | `--max-new-backlog`, `--max-backlog` | `FERRICSTORE_MAX_NEW_BACKLOG`, `FERRICSTORE_MAX_BACKLOG` | ADR-017 |
//! | `--max-connections` | `FERRICSTORE_MAX_CONNECTIONS` | `10000` (Elixir's `maxclients`) |
//! | `--frame-timeout-ms`, `--idle-timeout-ms`, `--send-timeout-ms` | `FERRICSTORE_NATIVE_FRAME_ASSEMBLY_TIMEOUT_MS`, `FERRICSTORE_NATIVE_IDLE_TIMEOUT_MS`, `FERRICSTORE_NATIVE_SEND_TIMEOUT_MS` | `15000`, `90000`, `15000` |
//! | `--max-response-bytes`, `--max-outbound-bytes` | `FERRICSTORE_NATIVE_MAX_RESPONSE_BYTES`, `FERRICSTORE_NATIVE_MAX_OUTBOUND_BYTES_PER_CONNECTION` | 64 MiB, 128 MiB |
//! | `--max-node-inbound-bytes`, `--max-node-outbound-bytes` | `FERRICSTORE_NATIVE_MAX_GLOBAL_INBOUND_BUFFER_BYTES`, `FERRICSTORE_NATIVE_MAX_GLOBAL_OUTBOUND_BYTES` | 256 MiB and 512 MiB, less on a small machine: a sixteenth of the memory, and a quarter but no less than 128 MiB (ADR-054) |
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
//! | `--http-enabled`, `--http-bind`, `--http-port` | `FERRICSTORE_HTTP_ENABLED`, `FERRICSTORE_HTTP_BIND`, `FERRICSTORE_HTTP_PORT` | `false`, `127.0.0.1`, `8080` (0 picks one): the HTTP API (ADR-038) |
//! | `--http-max-body-bytes`, `--http-max-batch-commands`, `--http-request-timeout-ms` | `FERRICSTORE_HTTP_MAX_BODY_BYTES`, `FERRICSTORE_HTTP_MAX_BATCH_COMMANDS`, `FERRICSTORE_HTTP_REQUEST_TIMEOUT_MS` | 1 MiB, `1000`, `30000` |
//! | `--http-max-connections`, `--http-max-in-flight`, `--http-max-keepalive-requests` | `FERRICSTORE_HTTP_MAX_CONNECTIONS`, `FERRICSTORE_HTTP_MAX_IN_FLIGHT_REQUESTS`, `FERRICSTORE_HTTP_MAX_KEEPALIVE_REQUESTS` | `1024`, `1024`, `1000` |
//! | `--http-idle-timeout-ms`, `--http-header-timeout-ms` | `FERRICSTORE_HTTP_IDLE_TIMEOUT_MS`, `FERRICSTORE_HTTP_HEADER_TIMEOUT_MS` | `60000`, `5000` |
//! | `--http-auth-cache-enabled`, `--http-auth-cache-ttl-ms`, `--http-auth-cache-max-entries` | `FERRICSTORE_HTTP_AUTH_CACHE_ENABLED`, `FERRICSTORE_HTTP_AUTH_CACHE_TTL_MS`, `FERRICSTORE_HTTP_AUTH_CACHE_MAX_ENTRIES` | `true`, `300000`, `10000` |
//! | `--http-tls-enabled`, `--http-tls-cert-file`, `--http-tls-key-file` | `FERRICSTORE_HTTP_TLS_ENABLED`, `FERRICSTORE_HTTP_TLS_CERT_FILE`, `FERRICSTORE_HTTP_TLS_KEY_FILE` | `false`; switched on, it needs both files |
//! | `--http-console-enabled` | `FERRICSTORE_HTTP_CONSOLE_ENABLED` | `false`; switched on, the HTTP listener serves the console under `/console` (ADR-038) |
//! | `--http-allowed-hosts` | `FERRICSTORE_HTTP_ALLOWED_HOSTS` | none; the host names, between commas, a browser's page may reach an HTTP listener without TLS under, besides an address and `localhost` (ADR-038) |
//! | `--backup-dir` | `FERRICSTORE_BACKUP_DIR` | off; a directory that is there, on another disk (ADR-049) |
//! | `--backup-sync-ms`, `--backup-base-hours`, `--backup-keep-days` | `FERRICSTORE_BACKUP_SYNC_MS`, `FERRICSTORE_BACKUP_BASE_HOURS`, `FERRICSTORE_BACKUP_KEEP_DAYS` | `5000`, `24`, `7`: what a lost machine loses, how often everything is copied again, and how far back a restore reaches |
//! | `--archive-url`, `--archive-classes` | `FERRICSTORE_ARCHIVE_URL`, `FERRICSTORE_ARCHIVE_CLASSES` | off; both or none: `s3://bucket/prefix`, where finished Flows are kept after their retention, and the classes, between commas, a type's policy may name. The `AWS_*` variables say how to reach it (ADR-068) |
//! | `--archive-max-wait-ms` | `FERRICSTORE_ARCHIVE_MAX_WAIT_MS` | `3600000`: how long a finished Flow waits for others to be written with |
//! | `--hold` | `FERRICSTORE_HOLD` | `false`; `true` opens a node that hands out no work and removes nothing by itself, to look at one restored (ADR-049) |
//!
//! Elixir's names for the same settings are read too:
//! `FERRICSTORE_SHARD_COUNT`, `FERRICSTORE_MAXCLIENTS` and
//! `FERRICSTORE_NATIVE_ADVERTISE_HOST`. The `FERRICSTORE_*` settings the node
//! does not read are named on standard error at start.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::time::Duration;

use wf_api_tcp::session::{Connections, InFlight};

use crate::supervision::log::Level;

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

/// The connection limits the settings give, under Elixir's names, over
/// `defaults`: Elixir's, less on a small machine (`capacity`).
///
/// # Errors
/// A limit that is not a positive number.
pub fn connections(
    settings: &BTreeMap<String, String>,
    defaults: Connections,
) -> Result<(Connections, InFlight), String> {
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

/// The most shards a node on its own runs by default, one a CPU.
const MAX_DEFAULT_SHARDS: u16 = 16;
/// Its default shard count when it cannot tell its host's CPUs.
const FALLBACK_DEFAULT_SHARDS: u16 = 4;
/// A group's member's default shard count, whatever its host's CPUs.
const MEMBER_SHARDS: u16 = 16;

/// The shard count `--shards` sets, else the default: on a node on its
/// own, a shard a CPU of the `cpus` its host has; on a group's member
/// (`member`), `16`, as the members share the shard count (an entry is one
/// shard's round, and a snapshot installs only on the count it was taken
/// with, ADR-018).
///
/// # Errors
/// A `--shards` that is not a number.
pub fn shards(
    settings: &BTreeMap<String, String>,
    member: bool,
    cpus: Option<usize>,
) -> Result<u16, String> {
    Ok(match number(settings, "FERRICSTORE_SHARDS")? {
        Some(shards) => shards,
        None if member => MEMBER_SHARDS,
        None => default_shards_for(cpus),
    })
}

/// A node on its own's default shard count on a host with `cpus` CPUs: one
/// a CPU, `1..=16`, or `4` when the count is unknown.
fn default_shards_for(cpus: Option<usize>) -> u16 {
    cpus.map_or(FALLBACK_DEFAULT_SHARDS, |n| {
        u16::try_from(n)
            .unwrap_or(MAX_DEFAULT_SHARDS)
            .clamp(1, MAX_DEFAULT_SHARDS)
    })
}

/// The setting `name`, a number, if given.
///
/// # Errors
/// A value that is not one.
pub fn number<T: FromStr>(
    settings: &BTreeMap<String, String>,
    name: &str,
) -> Result<Option<T>, String> {
    settings
        .get(name)
        .map(|value| {
            value
                .trim()
                .parse()
                .map_err(|_| format!("{name} needs a number, not {value:?}"))
        })
        .transpose()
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

mod archive;
mod arguments;
mod backup;
mod capacity;
mod flags;
mod http;
mod options;
mod report;
mod tls;
mod verbs;

pub use archive::{ArchiveSettings, archive};
pub use arguments::{Asked, command_line};
pub use backup::{backup, hold};
pub use capacity::{Machine, guard};
pub use flags::FLAGS;
pub use http::{HttpSettings, http};
pub use options::{Options, options};
pub use report::report_ignored;
pub use tls::{TlsSettings, tls};
pub use verbs::{At, Verb};

#[cfg(test)]
mod tests;
