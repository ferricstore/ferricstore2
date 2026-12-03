//! The queue node binary (ADR-011): opens the node in a data directory and
//! serves the FSNP queue commands on one TCP port.
//!
//! Every setting is a `FERRICSTORE_*` environment variable, and each has a
//! flag that overrides it (ADR-019):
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
//! | `--max-new-backlog`, `--max-backlog` | `FERRICSTORE_MAX_NEW_BACKLOG`, `FERRICSTORE_MAX_BACKLOG` | ADR-017 |
//! | `--max-connections` | `FERRICSTORE_MAX_CONNECTIONS` | `10000` (Elixir's `maxclients`) |
//! | `--frame-timeout-ms`, `--idle-timeout-ms`, `--send-timeout-ms` | `FERRICSTORE_NATIVE_FRAME_ASSEMBLY_TIMEOUT_MS`, `FERRICSTORE_NATIVE_IDLE_TIMEOUT_MS`, `FERRICSTORE_NATIVE_SEND_TIMEOUT_MS` | `15000`, `90000`, `15000` |
//! | `--max-response-bytes`, `--max-outbound-bytes` | `FERRICSTORE_NATIVE_MAX_RESPONSE_BYTES`, `FERRICSTORE_NATIVE_MAX_OUTBOUND_BYTES_PER_CONNECTION` | 64 MiB, 128 MiB |
//! | `--max-node-inbound-bytes`, `--max-node-outbound-bytes` | `FERRICSTORE_NATIVE_MAX_GLOBAL_INBOUND_BUFFER_BYTES`, `FERRICSTORE_NATIVE_MAX_GLOBAL_OUTBOUND_BYTES` | 256 MiB, 512 MiB |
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
//! does not read are named on standard error at start (`settings`).
//!
//! A replicated member exits with status 75 once a lost round stops it, for
//! its supervisor to restart it (ADR-018). Once listening it prints `READY
//! port=<port> shards=<n>`.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use wf_api_tcp::session::{Connections, Endpoint, InFlight, ServerInfo, serve};
use wf_application::commands::flow::NodeService;
use wf_node::composition::{Admission, QueueNode, QueueNodeConfig, Replica};
use wf_node::configuration::{self, Cluster, Local};
use wf_node::settings;
use wf_node::supervision::health;

/// The node allocates on every request; mimalloc's per-thread free lists
/// cost far less than the system allocator (ADR-015).
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// The environment's settings, Elixir's names read as the node's, then the
/// flags over them.
fn settings(arguments: &[String]) -> Result<BTreeMap<String, String>, String> {
    let mut settings = settings::read(
        std::env::vars()
            .filter(|(name, _)| name.starts_with("FERRICSTORE_") || name == "HOSTNAME")
            .collect(),
    )?;
    let mut pairs = arguments.iter();
    while let Some(flag) = pairs.next() {
        let value = pairs
            .next()
            .ok_or_else(|| format!("{flag} needs a value"))?;
        let (_, name) = settings::FLAGS
            .iter()
            .find(|(known, _)| *known == flag)
            .ok_or_else(|| format!("unknown flag {flag}"))?;
        settings.insert((*name).to_owned(), value.clone());
    }
    Ok(settings)
}

struct Options {
    data_dir: PathBuf,
    bind_host: String,
    advertise_host: String,
    port: u16,
    /// The client port clients are told, when not the one listened on.
    advertise_port: Option<u16>,
    peer_port: u16,
    health_port: Option<u16>,
    threads: Option<usize>,
    client_clock: bool,
    /// The listener's guards and each connection's in-flight limits.
    limits: (Connections, InFlight),
    config: QueueNodeConfig,
    snapshot_every: u64,
    keep_logs: u64,
    cluster: Option<Cluster>,
}

fn number<T: std::str::FromStr>(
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

fn options(settings: &BTreeMap<String, String>) -> Result<Options, String> {
    let text = |name: &str| {
        settings
            .get(name)
            .filter(|value| !value.is_empty())
            .cloned()
    };
    let data_dir = text("FERRICSTORE_DATA_DIR").ok_or("--data-dir is required")?;
    let bind_host = text("FERRICSTORE_BIND_HOST").unwrap_or_else(|| "127.0.0.1".into());
    let advertise_host = text("FERRICSTORE_ADVERTISE_HOST")
        .or_else(|| text("FERRICSTORE_NODE_NAME"))
        .or_else(|| text("HOSTNAME"))
        .unwrap_or_else(|| bind_host.clone());
    let port = number(settings, "FERRICSTORE_NATIVE_PORT")?.unwrap_or(6388);
    let advertise_port = settings
        .get("FERRICSTORE_NATIVE_ADVERTISE_PORT")
        .map(|_| settings::advertised_port(settings, port))
        .transpose()?;
    let peer_port = number(settings, "FERRICSTORE_PEER_PORT")?.unwrap_or(7388);
    let client_clock = match text("FERRICSTORE_CLIENT_CLOCK").as_deref() {
        None | Some("false") => false,
        Some("true") => true,
        Some(other) => return Err(format!("--client-clock needs true or false, not {other}")),
    };
    let defaults = QueueNodeConfig::default();
    let config = QueueNodeConfig {
        shards: number(settings, "FERRICSTORE_SHARDS")?.unwrap_or(defaults.shards),
        retention_ms: number(settings, "FERRICSTORE_RETENTION_MS")?
            .unwrap_or(defaults.retention_ms),
        admission: Admission {
            new_work: number(settings, "FERRICSTORE_MAX_NEW_BACKLOG")?
                .unwrap_or(defaults.admission.new_work),
            other: number(settings, "FERRICSTORE_MAX_BACKLOG")?.unwrap_or(defaults.admission.other),
        },
        ..defaults
    };
    let local = Local {
        host: advertise_host.clone(),
        port: advertise_port.unwrap_or(port),
        peer_port,
    };
    let lookup = |name: &str| settings.get(name).cloned();
    let cluster = configuration::cluster(&lookup, &local)?;
    Ok(Options {
        data_dir: PathBuf::from(data_dir),
        bind_host,
        advertise_host,
        port,
        advertise_port,
        peer_port,
        health_port: number(settings, "FERRICSTORE_HEALTH_PORT")?,
        threads: number(settings, "FERRICSTORE_THREADS")?,
        client_clock,
        limits: settings::connections(settings)?,
        config,
        snapshot_every: number(settings, "FERRICSTORE_SNAPSHOT_EVERY")?.unwrap_or(100_000),
        keep_logs: number(settings, "FERRICSTORE_KEEP_LOGS")?.unwrap_or(1_000),
        cluster,
    })
}

/// The client endpoints of a cluster's members, for `SHARDS`.
fn endpoints(cluster: Option<&Cluster>) -> BTreeMap<u64, Endpoint> {
    cluster
        .map(|cluster| {
            cluster
                .members
                .iter()
                .map(|(id, member)| {
                    let endpoint = Endpoint {
                        node: format!("ferricstore2-{id}"),
                        host: member.host.clone(),
                        port: member.port,
                    };
                    (*id, endpoint)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// What the handshake and the listener take from the options.
fn server_info(options: &Options, port: u16) -> ServerInfo {
    ServerInfo {
        node: options.cluster.as_ref().map_or_else(
            || "ferricstore2".to_owned(),
            |cluster| format!("ferricstore2-{}", cluster.id),
        ),
        host: options.advertise_host.clone(),
        port: options.advertise_port.unwrap_or(port),
        shard_count: options.config.shards,
        client_clock: options.client_clock,
        in_flight: options.limits.1,
        members: endpoints(options.cluster.as_ref()),
        // At most `--max-connections` at once (audit gap G67), and
        // Elixir's other connection limits (`settings::connections`).
        connections: options.limits.0,
        health: options.health_port.is_some(),
    }
}

fn run(options: Options) -> Result<(), String> {
    let node = Arc::new(open(&options)?);
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    if let Some(threads) = options.threads {
        builder.worker_threads(threads);
    }
    let runtime = builder
        .enable_io()
        .enable_time()
        .build()
        .map_err(|error| error.to_string())?;
    runtime.block_on(async move {
        let address = format!("{}:{}", options.bind_host, options.port);
        let listener = tokio::net::TcpListener::bind(&address)
            .await
            .map_err(|error| format!("{address}: {error}"))?;
        let port = listener
            .local_addr()
            .map_err(|error| error.to_string())?
            .port();
        if let Some(health_port) = options.health_port {
            let address = format!("{}:{health_port}", options.bind_host);
            let health = tokio::net::TcpListener::bind(&address)
                .await
                .map_err(|error| format!("{address}: {error}"))?;
            let probed = Arc::clone(&node);
            tokio::spawn(health::serve(health, Arc::new(move || probed.ready())));
        }
        let info = server_info(&options, port);
        let mut stdout = std::io::stdout();
        write!(stdout, "READY port={port} shards={}", options.config.shards)
            .and_then(|()| stdout.write_all(b"\n"))
            .and_then(|()| stdout.flush())
            .map_err(|error| error.to_string())?;
        let service: Arc<dyn NodeService> = Arc::clone(&node) as Arc<dyn NodeService>;
        let server = tokio::spawn(serve(listener, service, Arc::new(info)));
        let reason = poisoned(node).await;
        server.abort();
        Err(format!("{LOST} ({reason}); restart the node"))
    })
}

/// Opens the node: a member of its cluster, or on its own.
fn open(options: &Options) -> Result<QueueNode, String> {
    let Some(cluster) = &options.cluster else {
        return QueueNode::open(&options.data_dir, options.config)
            .map_err(|error| error.to_string());
    };
    let address = format!("{}:{}", options.bind_host, options.peer_port);
    let listener =
        std::net::TcpListener::bind(&address).map_err(|error| format!("{address}: {error}"))?;
    let replica = Replica {
        id: cluster.id,
        peers: cluster
            .members
            .iter()
            .map(|(id, member)| (*id, member.peer()))
            .collect(),
        voter: cluster.voter,
        listener,
        snapshot_every: options.snapshot_every,
        keep_logs: options.keep_logs,
        max_frame_bytes: wf_consensus::group::MAX_FRAME_BYTES,
    };
    QueueNode::open_replicated(&options.data_dir, options.config, replica)
        .map_err(|error| error.to_string())
}

/// Returns why, once a lost round stopped the node (fail-stop, ADR-018).
async fn poisoned(node: Arc<QueueNode>) -> String {
    while !node.poisoned() {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    node.lost()
        .unwrap_or_else(|| "no reason was kept".to_owned())
}

/// The exit status of a node a lost round stopped, for its supervisor to
/// restart it; it then rebuilds from the group's log.
const POISONED: u8 = 75;

/// The start of the failure of a node a lost round stopped; the reason and
/// what to do follow.
const LOST: &str = "a replicated round was lost";

/// Names on standard error the `FERRICSTORE_*` settings the node does not
/// read, as an Elixir node's configuration carried over may hold.
fn report_ignored(settings: &BTreeMap<String, String>) {
    let ignored = settings::ignored(settings);
    if ignored.is_empty() {
        return;
    }
    let mut stderr = std::io::stderr();
    // A failure to warn does not stop the node.
    let _reported = write!(
        stderr,
        "ferricstore2: these settings are not read by this node: {}",
        ignored.join(", ")
    )
    .and_then(|()| stderr.write_all(b"\n"));
}

fn main() -> ExitCode {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    match settings(&arguments)
        .inspect(report_ignored)
        .and_then(|settings| options(&settings))
        .and_then(run)
    {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            let status = if message.starts_with(LOST) {
                ExitCode::from(POISONED)
            } else {
                ExitCode::FAILURE
            };
            let mut stderr = std::io::stderr();
            // Nothing else can report a failure to write the failure.
            let _reported =
                write!(stderr, "ferricstore2: {message}").and_then(|()| stderr.write_all(b"\n"));
            status
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{options, server_info};

    fn settings(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[test]
    fn the_listener_takes_the_connection_limit_and_health_port_given() -> Result<(), String> {
        let base = [("FERRICSTORE_DATA_DIR", "/tmp/unused")];
        let plain = options(&settings(&base))?;
        let info = server_info(&plain, 6388);
        assert_eq!((info.connections.max, info.health), (10_000, false));
        let mut given = base.to_vec();
        given.extend([
            ("FERRICSTORE_MAX_CONNECTIONS", "7"),
            ("FERRICSTORE_HEALTH_PORT", "6389"),
        ]);
        let info = server_info(&options(&settings(&given))?, 6388);
        assert_eq!((info.connections.max, info.health), (7, true));
        Ok(())
    }
}
