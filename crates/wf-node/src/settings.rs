//! The node's settings (ADR-019): each a `FERRICSTORE_*` variable, with a
//! flag over it. Elixir's names for the same settings are read as the
//! node's, so an Elixir node's configuration carries over, and the
//! `FERRICSTORE_*` settings the node does not read are named at start.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::time::Duration;

use wf_api_tcp::session::{Connections, InFlight};

/// Each flag and the setting it sets.
pub const FLAGS: [(&str, &str); 32] = [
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

#[cfg(test)]
mod tests;
