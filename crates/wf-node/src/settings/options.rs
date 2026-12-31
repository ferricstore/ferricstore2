//! What the node runs with: every setting read once, with its default.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use wf_api_http::server::Settings;
use wf_api_tcp::session::{ClientRules, Connections, Endpoint, InFlight, ServerInfo};
use wf_storage::log::GroupLogLimits;

use crate::composition::{Admission, BackupConfig, QueueNodeConfig};
use crate::configuration::{self, Cluster, Local};

use super::Machine;
use super::capacity::Shares;

/// What the node runs with.
pub struct Options {
    /// Where the node keeps its log and state.
    pub data_dir: PathBuf,
    /// The host its listeners bind.
    pub bind_host: String,
    /// The host clients and other members are told.
    pub advertise_host: String,
    /// The client port it binds; 0 picks one.
    pub port: u16,
    /// The client port clients are told, when not the one listened on.
    pub advertise_port: Option<u16>,
    /// The port other members reach it on.
    pub peer_port: u16,
    /// The port its health probes answer on, when asked for.
    pub health_port: Option<u16>,
    /// The runtime's worker threads; Tokio's count when not given.
    pub threads: Option<usize>,
    /// Whether a command's `now_ms` reaches the node (ADR-015).
    pub client_clock: bool,
    /// Stop once standard input closes: a node an application started.
    pub stop_with_stdin: bool,
    /// How long a node sent a stop signal waits for its clients to go.
    pub shutdown_grace: Duration,
    /// The listener's guards and each connection's in-flight limits.
    pub limits: (Connections, InFlight),
    /// The TLS listener's settings, when TLS is on (ADR-028).
    pub tls: Option<super::TlsSettings>,
    /// The HTTP listener's settings, when it is on (ADR-038).
    pub http: Option<super::HttpSettings>,
    /// Protected mode and auto-save (ADR-030).
    pub access: super::AccessSettings,
    /// The shards, retention and admission the node opens with.
    pub config: QueueNodeConfig,
    /// What the node backs itself up to, when it does (ADR-049).
    pub backup: Option<BackupConfig>,
    /// Where it keeps finished Flows, when it does (ADR-068).
    pub archive: Option<super::ArchiveSettings>,
    /// Entries applied between a member's snapshots.
    pub snapshot_every: u64,
    /// Entries a member keeps in its log behind a snapshot.
    pub keep_logs: u64,
    /// The group the node is a member of, when it is in one.
    pub cluster: Option<Cluster>,
}

/// The node's options from `settings`, on `machine`.
///
/// # Errors
/// No data directory, or a setting that is not what its name asks for.
pub fn options(settings: &BTreeMap<String, String>, machine: Machine) -> Result<Options, String> {
    let text = |name: &str| {
        settings
            .get(name)
            .filter(|value| !value.is_empty())
            .cloned()
    };
    let data_dir = PathBuf::from(text("FERRICSTORE_DATA_DIR").ok_or("--data-dir is required")?);
    let bind_host = text("FERRICSTORE_BIND_HOST").unwrap_or_else(|| "127.0.0.1".into());
    let advertise_host = text("FERRICSTORE_ADVERTISE_HOST")
        .or_else(|| text("FERRICSTORE_NODE_NAME"))
        .or_else(|| text("HOSTNAME"))
        .unwrap_or_else(|| bind_host.clone());
    let port = super::number(settings, "FERRICSTORE_NATIVE_PORT")?.unwrap_or(6388);
    let advertise_port = settings
        .get("FERRICSTORE_NATIVE_ADVERTISE_PORT")
        .map(|_| super::advertised_port(settings, port))
        .transpose()?;
    let peer_port = super::number(settings, "FERRICSTORE_PEER_PORT")?.unwrap_or(7388);
    let client_clock = super::boolean(
        text("FERRICSTORE_CLIENT_CLOCK").as_deref(),
        "--client-clock",
    )?;
    let stop_with_stdin = super::stop_with_stdin(settings)?;
    let access = super::access(settings)?;
    let local = Local {
        host: advertise_host.clone(),
        port: advertise_port.unwrap_or(port),
        peer_port,
    };
    let lookup = |name: &str| settings.get(name).cloned();
    let cluster = configuration::cluster(&lookup, &local)?;
    let defaults = QueueNodeConfig::default();
    let guard = super::guard(settings, machine)?;
    let shares = Shares::of(guard.memory, defaults.log.max_queued_bytes);
    let config = QueueNodeConfig {
        shards: super::shards(settings, cluster.is_some(), machine.cpus)?,
        retention_ms: super::number(settings, "FERRICSTORE_RETENTION_MS")?
            .unwrap_or(defaults.retention_ms),
        admission: Admission {
            new_work: super::number(settings, "FERRICSTORE_MAX_NEW_BACKLOG")?
                .unwrap_or(defaults.admission.new_work),
            other: super::number(settings, "FERRICSTORE_MAX_BACKLOG")?
                .unwrap_or(defaults.admission.other),
        },
        acl_auto_save: access.acl_auto_save,
        held: super::hold(settings, cluster.is_some())?,
        guard,
        log: GroupLogLimits {
            max_queued_bytes: shares.queued,
            ..defaults.log
        },
        ..defaults
    };
    Ok(Options {
        backup: super::backup(settings, &data_dir)?,
        archive: super::archive(settings)?,
        data_dir,
        bind_host,
        advertise_host,
        port,
        advertise_port,
        peer_port,
        health_port: super::number(settings, "FERRICSTORE_HEALTH_PORT")?,
        threads: super::number(settings, "FERRICSTORE_THREADS")?,
        client_clock,
        stop_with_stdin,
        shutdown_grace: Duration::from_millis(
            super::number(settings, "FERRICSTORE_SHUTDOWN_GRACE_MS")?.unwrap_or(2_000),
        ),
        limits: super::connections(settings, shares.connections())?,
        tls: super::tls(settings)?,
        http: super::http(settings)?,
        access,
        config,
        snapshot_every: super::number(settings, "FERRICSTORE_SNAPSHOT_EVERY")?.unwrap_or(100_000),
        keep_logs: super::number(settings, "FERRICSTORE_KEEP_LOGS")?.unwrap_or(1_000),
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

impl Options {
    /// What the handshake and the native listener take from the options,
    /// serving on `port` and, with TLS, on `tls_port`.
    #[must_use]
    pub fn server_info(&self, (port, tls_port): (u16, Option<u16>)) -> ServerInfo {
        ServerInfo {
            node: self.cluster.as_ref().map_or_else(
                || "ferricstore2".to_owned(),
                |cluster| format!("ferricstore2-{}", cluster.id),
            ),
            host: self.advertise_host.clone(),
            port: self.advertise_port.unwrap_or(port),
            shard_count: self.config.shards,
            client_clock: self.client_clock,
            in_flight: self.limits.1,
            members: endpoints(self.cluster.as_ref()),
            // At most `--max-connections` at once (audit gap G67), and
            // Elixir's other connection limits (`settings::connections`).
            connections: self.limits.0,
            health: self.health_port.is_some(),
            tls_port,
            clients: ClientRules {
                require_tls: self.tls.as_ref().is_some_and(|tls| tls.required),
                protected_mode: self.access.protected_mode,
            },
        }
    }

    /// What the HTTP listener takes (ADR-038): its own limits, and what
    /// the node's other settings decide for every listener.
    #[must_use]
    pub fn http_limits(&self, http: &super::HttpSettings) -> Settings {
        Settings {
            max_response_bytes: usize::try_from(self.limits.0.max_response_bytes)
                .unwrap_or(usize::MAX),
            clients: wf_api_http::server::ClientRules {
                require_tls: self.tls.as_ref().is_some_and(|tls| tls.required),
                protected_mode: self.access.protected_mode,
            },
            client_clock: self.client_clock,
            health: self.health_port.is_some(),
            ..http.limits.clone()
        }
    }
}

#[cfg(test)]
mod tests;
