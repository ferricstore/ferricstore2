//! The queue node binary (ADR-011): opens the node in a data directory and
//! serves the FSNP queue commands on one TCP port, and, asked to, the same
//! commands over HTTP on another (ADR-038).
//!
//! Every setting is a `FERRICSTORE_*` environment variable with a flag over
//! it; `wf_node::settings` lists them (ADR-019).
//!
//! A replicated member exits with status 75 once a lost round stops it, for
//! its supervisor to restart it (ADR-018), and with status 1 once its
//! group's Raft core stopped by itself (ADR-046). Once listening it prints
//! `READY port=<port> shards=<n>`, then ` tls_port=<port>` when it serves TLS
//! and ` http_port=<port>` when it serves HTTP. Its log goes to standard error
//! (ADR-031). Started with `--stop-with-stdin true`, as an application
//! starts it as its child, it stops once its standard input closes. Sent
//! `SIGTERM` or `SIGINT`, it stops taking connections, tells its clients
//! to go (`GOAWAY`), lets the HTTP requests in flight finish, waits up to
//! `--shutdown-grace-ms` and exits with status 0 (ADR-033); a group's
//! leader first hands leadership on (ADR-034). `--version` and `--help`
//! print and exit; `restore` and `backup` work on a backup (ADR-049).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::Write;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::SystemTime;

use wf_api_http::server as web;
use wf_api_tcp::session::{Server, ServerInfo, Tls};
use wf_application::commands::flow::NodeService;
use wf_application::commands::gateway::Members;
use wf_archive::store::S3;
use wf_node::composition::{ArchiveConfig, QueueNode, Replica};
use wf_node::metrics::Sources;
use wf_node::settings::{self, ArchiveSettings, Asked, Machine, Options};
use wf_node::supervision::lifeline::{self, Stop};
use wf_node::supervision::{allocator, health, log};
use wf_node::verbs;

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

/// The line that tells whoever started the node it listens, and where.
fn ready_line(port: u16, shards: u16, tls_port: Option<u16>, http_port: Option<u16>) -> String {
    let tls = tls_port.map_or_else(String::new, |port| format!(" tls_port={port}"));
    let http = http_port.map_or_else(String::new, |port| format!(" http_port={port}"));
    format!("READY port={port} shards={shards}{tls}{http}")
}

/// The socket address of `port` on `host`: an IPv6 address is bracketed.
fn address(host: &str, port: u16) -> String {
    if host.parse::<std::net::Ipv6Addr>().is_ok() {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// Binds `host:port`: the listener and the port it holds.
async fn bind(host: &str, port: u16) -> Result<(tokio::net::TcpListener, u16), String> {
    let address = address(host, port);
    let listener = tokio::net::TcpListener::bind(&address)
        .await
        .map_err(|error| format!("{address}: {error}"))?;
    let port = listener
        .local_addr()
        .map_err(|error| error.to_string())?
        .port();
    Ok((listener, port))
}

/// The certificates and keys of the listeners that serve TLS.
type Certificates = (Option<Arc<Tls>>, Option<Arc<web::Tls>>);

fn run(options: Options) -> Result<(), String> {
    let started = SystemTime::now();
    // The certificates and keys load before the node opens, so a bad file
    // stops the start at once.
    let tls = options
        .tls
        .as_ref()
        .map(|tls| Tls::from_files(&tls.cert, &tls.key, tls.ca.as_deref()).map(Arc::new))
        .transpose()?;
    let http_tls = options
        .http
        .as_ref()
        .and_then(|http| http.tls.as_ref())
        .map(|(cert, key)| web::Tls::from_files(cert, key).map(Arc::new))
        .transpose()?;
    let mut node = open(&options)?;
    if let Some(settings) = &options.archive {
        archive(&mut node, settings)?;
    }
    let node = Arc::new(node);
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    if let Some(threads) = options.threads {
        builder.worker_threads(threads);
    }
    let runtime = builder
        .enable_io()
        .enable_time()
        .build()
        .map_err(|error| error.to_string())?;
    runtime.block_on(serve(options, (node, started), (tls, http_tls)))
}

/// Serves `node`, whose process started at `started`, on its listeners until
/// it is stopped or a round is lost.
async fn serve(
    options: Options,
    (node, started): (Arc<QueueNode>, SystemTime),
    tls: Certificates,
) -> Result<(), String> {
    // Before any client can come, and before whoever started it hears that it is
    // ready: a signal ends the process at once until then.
    let requests = Arc::new(lifeline::Requests::default());
    lifeline::watch_signals(&requests)?;
    let (listener, port) = bind(&options.bind_host, options.port).await?;
    // Not ready once the node stops, so a balancer sends it nothing new.
    let serving = Arc::new(AtomicBool::new(true));
    let ready: health::Ready = {
        let (probed, serving) = (Arc::clone(&node), Arc::clone(&serving));
        Arc::new(move || serving.load(Ordering::Acquire) && probed.ready())
    };
    let sources = Arc::new(Sources::new(Arc::clone(&node), Arc::clone(&ready), started));
    if let Some(health_port) = options.health_port {
        let told = Arc::clone(&sources);
        let page: health::MakePage = Arc::new(move || told.page());
        let (health, _port) = bind(&options.bind_host, health_port).await?;
        tokio::spawn(health::serve(health, Arc::clone(&ready), page));
    }
    let secured = match (&options.tls, tls.0) {
        (Some(settings), Some(tls)) => {
            let (listener, port) = bind(&options.bind_host, settings.port).await?;
            Some((listener, tls, port))
        }
        _ => None,
    };
    let tls_port = secured.as_ref().map(|(_, _, port)| *port);
    let advertised_tls = options
        .tls
        .as_ref()
        .and_then(|tls| tls.advertise_port)
        .or(tls_port);
    let info = Arc::new(options.server_info((port, advertised_tls)));
    let service: Arc<dyn NodeService> = Arc::clone(&node) as Arc<dyn NodeService>;
    let http = match &options.http {
        Some(settings) => {
            let (listener, port) = bind(&settings.host, settings.port).await?;
            let behind = http_node(&node, &info, Arc::clone(&ready));
            let limits = options.http_limits(settings);
            let server = web::Server::start(listener, tls.1, behind, limits)?;
            sources.serves_http(server.gauge());
            Some((server, port))
        }
        None => None,
    };
    let http_port = http.as_ref().map(|(_, port)| *port);
    let line = ready_line(port, options.config.shards, tls_port, http_port);
    let mut stdout = std::io::stdout();
    stdout
        .write_all(line.as_bytes())
        .and_then(|()| stdout.write_all(b"\n"))
        .and_then(|()| stdout.flush())
        .map_err(|error| error.to_string())?;
    tracing::info!("serving: {line}");
    let secured = secured.map(|(listener, tls, _port)| (listener, tls));
    let server = Server::start(listener, secured, service, info);
    sources.serves(server.gauge());
    let forming = Arc::clone(&node);
    let forming_task = tokio::spawn(async move { forming.raise_new_group().await });
    if options.stop_with_stdin {
        lifeline::watch_stdin(&requests);
    }
    let itself = || {
        if node.poisoned() {
            let reason = node.lost();
            return Some(Stop::Lost(
                reason.unwrap_or_else(|| "no reason was kept".to_owned()),
            ));
        }
        node.failed().map(Stop::Failed)
    };
    let stopped = lifeline::stopped(itself, requests).await;
    forming_task.abort();
    match stopped {
        Stop::Lost(reason) => Err(format!("{LOST} ({reason}); restart the node")),
        Stop::Failed(reason) => Err(format!("{FAILED} ({reason}); restart the node")),
        Stop::InputClosed => Ok(()),
        Stop::Signaled(_) => {
            serving.store(false, Ordering::Release);
            // A leader hands leadership on first, so its group elects no
            // one (ADR-034); its clients are sent to the new leader.
            let (stepping, grace) = (Arc::clone(&node), options.shutdown_grace);
            let _leads = tokio::task::spawn_blocking(move || stepping.hand_over(grace)).await;
            // Both listeners stop together, each within the grace.
            let http = http.map(|(http, _port)| tokio::spawn(http.drain(grace)));
            let open = server.drain(grace).await;
            let http_open = match http {
                Some(draining) => draining.await.unwrap_or(0),
                None => 0,
            };
            tracing::info!("stopped with {open} connections still open, {http_open} over HTTP");
            Ok(())
        }
    }
}

/// The node as its HTTP listener sees it (ADR-038).
fn http_node(node: &Arc<QueueNode>, info: &Arc<ServerInfo>, ready: health::Ready) -> web::Node {
    let (leading, taking) = (Arc::clone(node), Arc::clone(&ready));
    web::Node {
        service: Arc::clone(node) as Arc<dyn NodeService>,
        members: Arc::clone(info) as Arc<dyn Members + Send + Sync>,
        ready,
        leads: Arc::new(move || taking() && leading.leads()),
    }
}

/// Opens the node: a member of its cluster, or on its own.
fn open(options: &Options) -> Result<QueueNode, String> {
    let Some(cluster) = &options.cluster else {
        let opened = match &options.backup {
            Some(backup) => {
                QueueNode::open_backed_up(&options.data_dir, options.config, backup.clone())
            }
            None => QueueNode::open(&options.data_dir, options.config),
        };
        return opened.map_err(|error| error.to_string());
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
    let (data_dir, config) = (&options.data_dir, options.config);
    let opened = match &options.backup {
        Some(backup) => {
            QueueNode::open_replicated_backed_up(data_dir, config, replica, backup.clone())
        }
        None => QueueNode::open_replicated(data_dir, config, replica),
    };
    opened.map_err(|error| error.to_string())
}

/// Has `node` keep finished Flows where `settings` say (ADR-068). The store is
/// not asked: one that cannot be reached stops no node.
fn archive(node: &mut QueueNode, settings: &ArchiveSettings) -> Result<(), String> {
    let store = S3::from_env(&settings.bucket).map_err(|error| error.to_string())?;
    let config = ArchiveConfig {
        store: Arc::new(store),
        prefix: settings.prefix.clone(),
        classes: settings.classes.clone(),
        max_wait: settings.max_wait,
        abandoned_after: ArchiveConfig::ABANDONED_AFTER,
    };
    node.archive_to(config).map_err(|error| error.to_string())
}

/// The exit status of a node a lost round stopped, for its supervisor to
/// restart it; it then rebuilds from the group's log.
const POISONED: u8 = 75;

/// The start of the failure of a node a lost round stopped; the reason and
/// what to do follow.
const LOST: &str = "a replicated round was lost";

/// The start of the failure of a node whose group's Raft core stopped by
/// itself (ADR-046), which exits with status 1: unlike a lost round's stop,
/// a fault to look into, though starting the node again recovers it.
const FAILED: &str = "the group's consensus core stopped";

/// Prints `text`, an answer of the binary's own.
fn print(text: &str) -> Result<(), String> {
    let mut stdout = std::io::stdout();
    stdout
        .write_all(text.as_bytes())
        .and_then(|()| stdout.flush())
        .map_err(|error| error.to_string())
}

/// Answers `--version` and `--help`, does what is asked of a backup, or runs
/// the node as told.
fn start(arguments: &[String]) -> Result<(), String> {
    let flags = match settings::command_line(arguments)? {
        Asked::Run(flags) => flags,
        Asked::Print(text) => return print(&text),
        Asked::Do(verb) => return print(&verbs::perform(&verb)?),
    };
    let settings = settings(flags)?;
    let options = settings::options(&settings, Machine::here());
    // First, as it may start the binary again (ADR-056).
    let allocator = options.as_ref().map_or(Ok(()), |options| {
        allocator::give_back_soon(&options.config.guard)
    });
    settings::report_ignored(&settings);
    log::start(settings::log_level(&settings)?)?;
    if let Err(reason) = allocator {
        tracing::warn!("memory freed is given back after a second, not 100 ms: {reason}");
    }
    run(options?)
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
    use super::{address, ready_line};

    #[test]
    fn an_ipv6_host_is_bracketed_in_its_address() {
        for (host, bound) in [
            ("127.0.0.1", "127.0.0.1:8080"),
            ("localhost", "localhost:8080"),
            ("::1", "[::1]:8080"),
            ("::", "[::]:8080"),
            ("[::1]", "[::1]:8080"),
        ] {
            assert_eq!(address(host, 8080), bound);
        }
    }

    #[test]
    fn the_ready_line_names_each_port_served() {
        for (tls, http, line) in [
            (None, None, "READY port=6388 shards=4"),
            (Some(6390), None, "READY port=6388 shards=4 tls_port=6390"),
            (None, Some(8080), "READY port=6388 shards=4 http_port=8080"),
            (
                Some(6390),
                Some(8080),
                "READY port=6388 shards=4 tls_port=6390 http_port=8080",
            ),
        ] {
            assert_eq!(ready_line(6388, 4, tls, http), line);
        }
    }
}
