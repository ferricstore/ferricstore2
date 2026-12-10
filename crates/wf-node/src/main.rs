//! The queue node binary (ADR-011): opens the node in a data directory and
//! serves the FSNP queue commands on one TCP port.
//!
//! Every setting is a `FERRICSTORE_*` environment variable with a flag over
//! it; `wf_node::settings` lists them (ADR-019).
//!
//! A replicated member exits with status 75 once a lost round stops it, for
//! its supervisor to restart it (ADR-018). Once listening it prints `READY
//! port=<port> shards=<n>`, and ` tls_port=<port>` when it serves TLS. Its
//! log goes to standard error (ADR-031). Started with `--stop-with-stdin
//! true`, as an application starts it as its child, it stops once its
//! standard input closes. Sent `SIGTERM` or `SIGINT`, it stops taking
//! connections, tells its clients to go (`GOAWAY`), waits for them up to
//! `--shutdown-grace-ms` and exits with status 0 (ADR-033); a group's
//! leader first hands leadership on (ADR-034). `--version` and `--help`
//! print and exit.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use wf_api_tcp::session::{ClientRules, Connections, Endpoint, InFlight, Server, ServerInfo, Tls};
use wf_application::commands::flow::NodeService;
use wf_node::composition::{Admission, QueueNode, QueueNodeConfig, Replica};
use wf_node::configuration::{self, Cluster, Local};
use wf_node::settings::{self, Asked};
use wf_node::supervision::health;
use wf_node::supervision::lifeline::{self, Stop};

/// The node allocates on every request; mimalloc's per-thread free lists
/// cost far less than the system allocator (ADR-015).
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// The environment's settings, Elixir's names read as the node's, then the
/// flags' over them.
fn settings(flags: Vec<(&str, String)>) -> Result<BTreeMap<String, String>, String> {
    let mut settings = settings::read(
        std::env::vars()
            .filter(|(name, _)| name.starts_with("FERRICSTORE_") || name == "HOSTNAME")
            .collect(),
    )?;
    settings.extend(
        flags
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value)),
    );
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
    /// Stop once standard input closes: a node an application started.
    stop_with_stdin: bool,
    /// How long a node sent a stop signal waits for its clients to go.
    shutdown_grace: Duration,
    /// The listener's guards and each connection's in-flight limits.
    limits: (Connections, InFlight),
    /// The TLS listener's settings, when TLS is on (ADR-028).
    tls: Option<settings::TlsSettings>,
    /// Protected mode and auto-save (ADR-030).
    access: settings::AccessSettings,
    config: QueueNodeConfig,
    snapshot_every: u64,
    keep_logs: u64,
    cluster: Option<Cluster>,
}

/// The node's options from `settings`, on a host with `cpus` CPUs (none
/// when it cannot tell).
fn options(settings: &BTreeMap<String, String>, cpus: Option<usize>) -> Result<Options, String> {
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
    let port = settings::number(settings, "FERRICSTORE_NATIVE_PORT")?.unwrap_or(6388);
    let advertise_port = settings
        .get("FERRICSTORE_NATIVE_ADVERTISE_PORT")
        .map(|_| settings::advertised_port(settings, port))
        .transpose()?;
    let peer_port = settings::number(settings, "FERRICSTORE_PEER_PORT")?.unwrap_or(7388);
    let client_clock = settings::boolean(
        text("FERRICSTORE_CLIENT_CLOCK").as_deref(),
        "--client-clock",
    )?;
    let stop_with_stdin = settings::stop_with_stdin(settings)?;
    let access = settings::access(settings)?;
    let local = Local {
        host: advertise_host.clone(),
        port: advertise_port.unwrap_or(port),
        peer_port,
    };
    let lookup = |name: &str| settings.get(name).cloned();
    let cluster = configuration::cluster(&lookup, &local)?;
    let defaults = QueueNodeConfig::default();
    let config = QueueNodeConfig {
        shards: settings::shards(settings, cluster.is_some(), cpus)?,
        retention_ms: settings::number(settings, "FERRICSTORE_RETENTION_MS")?
            .unwrap_or(defaults.retention_ms),
        admission: Admission {
            new_work: settings::number(settings, "FERRICSTORE_MAX_NEW_BACKLOG")?
                .unwrap_or(defaults.admission.new_work),
            other: settings::number(settings, "FERRICSTORE_MAX_BACKLOG")?
                .unwrap_or(defaults.admission.other),
        },
        acl_auto_save: access.acl_auto_save,
        ..defaults
    };
    Ok(Options {
        data_dir: PathBuf::from(data_dir),
        bind_host,
        advertise_host,
        port,
        advertise_port,
        peer_port,
        health_port: settings::number(settings, "FERRICSTORE_HEALTH_PORT")?,
        threads: settings::number(settings, "FERRICSTORE_THREADS")?,
        client_clock,
        stop_with_stdin,
        shutdown_grace: Duration::from_millis(
            settings::number(settings, "FERRICSTORE_SHUTDOWN_GRACE_MS")?.unwrap_or(2_000),
        ),
        limits: settings::connections(settings)?,
        tls: settings::tls(settings)?,
        access,
        config,
        snapshot_every: settings::number(settings, "FERRICSTORE_SNAPSHOT_EVERY")?
            .unwrap_or(100_000),
        keep_logs: settings::number(settings, "FERRICSTORE_KEEP_LOGS")?.unwrap_or(1_000),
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
fn server_info(options: &Options, (port, tls_port): (u16, Option<u16>)) -> ServerInfo {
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
        tls_port,
        clients: ClientRules {
            require_tls: options.tls.as_ref().is_some_and(|tls| tls.required),
            protected_mode: options.access.protected_mode,
        },
    }
}

fn run(options: Options) -> Result<(), String> {
    // The certificate and key load before the node opens, so a bad file
    // stops the start at once.
    let tls = options
        .tls
        .as_ref()
        .map(|tls| Tls::from_files(&tls.cert, &tls.key, tls.ca.as_deref()).map(Arc::new))
        .transpose()?;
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
        // Not ready once the node stops, so a balancer sends it nothing new.
        let serving = Arc::new(AtomicBool::new(true));
        if let Some(health_port) = options.health_port {
            let address = format!("{}:{health_port}", options.bind_host);
            let health = tokio::net::TcpListener::bind(&address)
                .await
                .map_err(|error| format!("{address}: {error}"))?;
            let (probed, serving) = (Arc::clone(&node), Arc::clone(&serving));
            let ready = move || serving.load(Ordering::Acquire) && probed.ready();
            tokio::spawn(health::serve(health, Arc::new(ready)));
        }
        let secured = match (&options.tls, tls) {
            (Some(settings), Some(tls)) => {
                let address = format!("{}:{}", options.bind_host, settings.port);
                let listener = tokio::net::TcpListener::bind(&address)
                    .await
                    .map_err(|error| format!("{address}: {error}"))?;
                Some((listener, tls))
            }
            _ => None,
        };
        let tls_port = secured
            .as_ref()
            .map(|(listener, _)| listener.local_addr().map(|address| address.port()))
            .transpose()
            .map_err(|error| error.to_string())?;
        let advertised_tls = options
            .tls
            .as_ref()
            .and_then(|tls| tls.advertise_port)
            .or(tls_port);
        let info = server_info(&options, (port, advertised_tls));
        let mut stdout = std::io::stdout();
        let tls_ready = tls_port.map_or_else(String::new, |tls| format!(" tls_port={tls}"));
        let shards = options.config.shards;
        write!(stdout, "READY port={port} shards={shards}{tls_ready}")
            .and_then(|()| stdout.write_all(b"\n"))
            .and_then(|()| stdout.flush())
            .map_err(|error| error.to_string())?;
        tracing::info!("serving on port {port}{tls_ready}, {shards} shards");
        let service: Arc<dyn NodeService> = Arc::clone(&node) as Arc<dyn NodeService>;
        let server = Server::start(listener, secured, service, Arc::new(info));
        let requests = Arc::new(lifeline::Requests::default());
        if options.stop_with_stdin {
            lifeline::watch_stdin(&requests);
        }
        lifeline::watch_signals(&requests)?;
        let lost = || {
            node.poisoned().then(|| {
                node.lost()
                    .unwrap_or_else(|| "no reason was kept".to_owned())
            })
        };
        match lifeline::stopped(lost, requests).await {
            Stop::Lost(reason) => Err(format!("{LOST} ({reason}); restart the node")),
            Stop::InputClosed => Ok(()),
            Stop::Signaled(_) => {
                serving.store(false, Ordering::Release);
                // A leader hands leadership on first, so its group elects no
                // one (ADR-034); its clients are sent to the new leader.
                let (stepping, grace) = (Arc::clone(&node), options.shutdown_grace);
                let _leads = tokio::task::spawn_blocking(move || stepping.hand_over(grace)).await;
                let open = server.drain(grace).await;
                tracing::info!("stopped with {open} connections still open");
                Ok(())
            }
        }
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

/// The exit status of a node a lost round stopped, for its supervisor to
/// restart it; it then rebuilds from the group's log.
const POISONED: u8 = 75;

/// The start of the failure of a node a lost round stopped; the reason and
/// what to do follow.
const LOST: &str = "a replicated round was lost";

/// Answers `--version` and `--help`, or runs the node as told.
fn start(arguments: &[String]) -> Result<(), String> {
    let flags = match settings::command_line(arguments)? {
        Asked::Run(flags) => flags,
        Asked::Print(text) => {
            let mut stdout = std::io::stdout();
            return stdout
                .write_all(text.as_bytes())
                .and_then(|()| stdout.flush())
                .map_err(|error| error.to_string());
        }
    };
    let settings = settings(flags)?;
    settings::report_ignored(&settings);
    wf_node::supervision::log::start(settings::log_level(&settings)?)?;
    let cpus = std::thread::available_parallelism().ok().map(usize::from);
    run(options(&settings, cpus)?)
}

fn main() -> ExitCode {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    match start(&arguments) {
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
        let plain = options(&settings(&base), None)?;
        let info = server_info(&plain, (6388, None));
        assert_eq!((info.connections.max, info.health), (10_000, false));
        let mut given = base.to_vec();
        given.extend([
            ("FERRICSTORE_MAX_CONNECTIONS", "7"),
            ("FERRICSTORE_HEALTH_PORT", "6389"),
        ]);
        let info = server_info(&options(&settings(&given), None)?, (6388, None));
        assert_eq!((info.connections.max, info.health), (7, true));
        Ok(())
    }
}
