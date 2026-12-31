//! The node's metrics page (ADR-051): what the node did and how it stands,
//! as Prometheus reads it. A name, once released, is a contract, and none of
//! them holds anything a client named.

mod archive;
#[cfg(test)]
mod tests;
mod text;

use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};

use wf_consensus::group::Status;
use wf_ports::consensus::reserves::Left;
use wf_storage::log::{LogReading, SYNC_BOUNDS_NS};
use wf_storage::usage;

use crate::composition::{BackupStanding, Measures, QueueNode, ShardMeasures};
use crate::supervision::health::Ready;

pub use text::MEDIA_TYPE;
use text::{Page, Seconds, moment};

/// What the page is made from.
pub struct Sources {
    node: Arc<QueueNode>,
    ready: Ready,
    started: SystemTime,
    /// The listeners' connections, once they are served.
    native: OnceLock<wf_api_tcp::session::Gauge>,
    http: OnceLock<wf_api_http::server::Gauge>,
}

/// What a listener tells of its connections.
struct Listener {
    name: &'static str,
    open: u64,
    limit: u32,
    accepted: u64,
}

impl Sources {
    /// The page of `node`, ready while `ready` says so, whose process started
    /// at `started`.
    #[must_use]
    pub const fn new(node: Arc<QueueNode>, ready: Ready, started: SystemTime) -> Self {
        Self {
            node,
            ready,
            started,
            native: OnceLock::new(),
            http: OnceLock::new(),
        }
    }

    /// The node serves its own protocol.
    pub fn serves(&self, native: wf_api_tcp::session::Gauge) {
        // It starts to once.
        let _kept = self.native.set(native);
    }

    /// The node serves HTTP.
    pub fn serves_http(&self, http: wf_api_http::server::Gauge) {
        let _kept = self.http.set(http);
    }

    /// The page now. It waits up to a second for the shards and looks at the
    /// node's files, so it is not for a thread that must not wait.
    #[must_use]
    pub fn page(&self) -> String {
        let mut page = Page::default();
        self.process(&mut page);
        let measures = self.node.measure();
        node(&mut page, &measures);
        self.listeners(&mut page);
        page.text()
    }

    /// The process itself.
    fn process(&self, page: &mut Page) {
        page.gauge("ferricstore_build_info", "The node's version; always 1.")
            .by("version", [(env!("CARGO_PKG_VERSION"), 1)]);
        page.gauge(
            "ferricstore_ready",
            "Whether the node is ready for clients.",
        )
        .is(u8::from((self.ready)()));
        page.gauge("process_start_time_seconds", "When the process started.")
            .is(moment(self.started));
        if let Some(bytes) = usage::Resident::open().and_then(|held| held.read()) {
            page.gauge("process_resident_memory_bytes", "Memory the process holds.")
                .is(bytes);
        }
    }

    /// The listeners' connections and answers.
    fn listeners(&self, page: &mut Page) {
        let native = self.native.get().map(|gauge| Listener {
            name: "native",
            open: gauge.open(),
            limit: gauge.limit(),
            accepted: gauge.accepted(),
        });
        let http = self.http.get().map(|gauge| Listener {
            name: "http",
            open: gauge.open(),
            limit: gauge.limit(),
            accepted: gauge.accepted(),
        });
        let served: Vec<Listener> = native.into_iter().chain(http).collect();
        page.gauge("ferricstore_connections", "Connections open now.")
            .by("listener", served.iter().map(|one| (one.name, one.open)));
        page.gauge(
            "ferricstore_connections_limit",
            "The most connections held at once; more wait.",
        )
        .by("listener", served.iter().map(|one| (one.name, one.limit)));
        page.counter(
            "ferricstore_connections_accepted_total",
            "Connections taken.",
        )
        .by(
            "listener",
            served.iter().map(|one| (one.name, one.accepted)),
        );
        if let Some(gauge) = self.http.get() {
            page.counter(
                "ferricstore_http_requests_total",
                "HTTP requests answered, by status.",
            )
            .by("status", gauge.answers());
        }
    }
}

/// Everything the node measures of itself.
fn node(page: &mut Page, measures: &Measures) {
    shards(page, &measures.shards);
    page.counter(
        "ferricstore_flow_events_total",
        "Changes to Flows this node decided, by the history's names; reclaimed is a claim of an \
         ended lease, expired a removal at retention's end.",
    )
    .by("event", measures.events.iter().copied());
    page.counter(
        "ferricstore_busy_refusals_total",
        "Requests refused as busy: those that start Flows, and the others.",
    )
    .by(
        "work",
        [("new", measures.busy_new), ("other", measures.busy_other)],
    );
    log(page, &measures.log);
    page.gauge(
        "ferricstore_disk_bytes",
        "Bytes of files, by what they hold.",
    )
    .by("store", measures.disk.stores.iter().copied());
    limits(page, measures);
    if let Some(written) = measures.disk.snapshot {
        page.gauge(
            "ferricstore_snapshot_timestamp_seconds",
            "When the newest snapshot was written.",
        )
        .is(moment(written));
    }
    if let Some(status) = &measures.group {
        group(page, status);
    }
    if let Some(standing) = &measures.archive {
        archive::archive(page, standing);
    }
    if let Some(standing) = &measures.backup {
        backup(page, standing);
    }
}

/// The memory and the disk the node stays within (ADR-054).
fn limits(page: &mut Page, measures: &Measures) {
    if let Some(space) = measures.space {
        page.gauge(
            "ferricstore_disk_free_bytes",
            "Bytes free on the disk the node's files are on.",
        )
        .is(space.free);
        page.gauge(
            "ferricstore_disk_size_bytes",
            "All the bytes of the disk the node's files are on.",
        )
        .is(space.size);
    }
    if let Some(limit) = measures.memory_limit {
        page.gauge(
            "ferricstore_memory_limit_bytes",
            "The memory the process may hold: short of it, the node refuses new Flows.",
        )
        .is(limit);
    }
    page.gauge(
        "ferricstore_short_of",
        "Whether the node is short of memory or disk, or most of the group it leads is, and refuses new Flows as busy.",
    )
    .by(
        "resource",
        measures
            .short
            .iter()
            .map(|(name, short)| (*name, u8::from(*short))),
    );
    page.gauge(
        "ferricstore_full",
        "Whether hardly any of it is left, and the node also refuses what only adds to Flows as busy.",
    )
    .by(
        "resource",
        measures
            .full
            .iter()
            .map(|(name, full)| (*name, u8::from(*full))),
    );
}

/// The shards' Flows and queues.
fn shards(page: &mut Page, shards: &[ShardMeasures]) {
    let each = |of: fn(&ShardMeasures) -> u64| shards.iter().map(of).enumerate();
    page.gauge(
        "ferricstore_flows_waiting",
        "Flows that wait for a worker, now or for their time.",
    )
    .by("shard", each(|shard| shard.waiting));
    page.gauge("ferricstore_flows_leased", "Flows a worker holds.")
        .by("shard", each(|shard| shard.leased));
    page.gauge(
        "ferricstore_shard_backlog_items",
        "Items sent to the shard that it has not taken yet.",
    )
    .by("shard", each(|shard| shard.backlog));
    let waited = shards.iter().enumerate().filter_map(|(index, shard)| {
        let waited = Duration::from_millis(shard.oldest_due_ms?);
        Some((index, Seconds(Some(waited))))
    });
    page.gauge(
        "ferricstore_oldest_due_age_seconds",
        "How long the Flow that waits longest has been due; 0 with none.",
    )
    .by("shard", waited);
}

/// The log's writes.
fn log(page: &mut Page, log: &LogReading) {
    page.histogram(
        (
            "ferricstore_log_sync_duration_seconds",
            "How long a write of the log and its sync took.",
        ),
        SYNC_BOUNDS_NS.into_iter().map(Duration::from_nanos),
        &log.syncs.counts,
        Duration::from_nanos(log.syncs.total_ns),
    );
    page.counter(
        "ferricstore_log_written_bytes_total",
        "Bytes written to the log.",
    )
    .is(log.written_bytes);
    page.gauge(
        "ferricstore_log_queued_bytes",
        "Bytes that wait for the log.",
    )
    .is(log.queued_bytes);
    page.gauge(
        "ferricstore_log_failed",
        "Whether the log failed: the node takes no write until it is restarted.",
    )
    .is(u8::from(log.failed));
}

/// One of the levels a member says it is at.
type Level = fn(&Left) -> u8;

/// The node's place in its group, and on its leader the others'.
fn group(page: &mut Page, status: &Status) {
    for (name, help, holds) in [
        (
            "ferricstore_group_leads",
            "Whether this member leads its group.",
            status.leads,
        ),
        (
            "ferricstore_group_has_leader",
            "Whether this member knows a leader.",
            status.leader.is_some(),
        ),
        (
            "ferricstore_group_votes",
            "Whether this member votes.",
            status.votes,
        ),
    ] {
        page.gauge(name, help).is(u8::from(holds));
    }
    for (name, help, at) in [
        (
            "ferricstore_group_term",
            "The group's term.",
            Some(status.term),
        ),
        (
            "ferricstore_group_last_log_index",
            "The last entry in this member's log.",
            status.last_log,
        ),
        (
            "ferricstore_group_applied_index",
            "The last entry this member applied.",
            status.applied,
        ),
        (
            "ferricstore_group_snapshot_index",
            "The last entry in this member's newest snapshot.",
            status.snapshot,
        ),
    ] {
        if let Some(at) = at {
            page.gauge(name, help).is(at);
        }
    }
    if status.others.is_empty() {
        return;
    }
    let others = status.others.iter();
    page.gauge(
        "ferricstore_group_member_lag_entries",
        "On the leader: entries the member does not hold yet.",
    )
    .by("member", others.clone().map(|one| (one.member, one.behind)));
    page.gauge(
        "ferricstore_group_member_silence_seconds",
        "On the leader: since the member last answered it; +Inf before it did.",
    )
    .by(
        "member",
        others.clone().map(|one| (one.member, Seconds(one.silent))),
    );
    let levels: [(_, _, Level); 2] = [
        (
            "ferricstore_group_member_memory_level",
            "On the leader: how far the member's memory has run down, 0 with room to 5 with none, when it said so lately.",
            |left| left.memory,
        ),
        (
            "ferricstore_group_member_disk_level",
            "On the leader: how far the member's disk has run down, 0 with room to 5 with none, when it said so lately.",
            |left| left.disk,
        ),
    ];
    for (name, help, level) in levels {
        let told = others
            .clone()
            .filter_map(|one| Some((one.member, one.left?)));
        page.gauge(name, help)
            .by("member", told.map(|(member, left)| (member, level(&left))));
    }
}

/// The node's backup of itself.
fn backup(page: &mut Page, standing: &BackupStanding) {
    for (name, help, at) in [
        (
            "ferricstore_backup_timestamp_seconds",
            "The newest moment the backup holds.",
            standing.copied,
        ),
        (
            "ferricstore_backup_base_timestamp_seconds",
            "When the backup's newest base was taken.",
            standing.base,
        ),
    ] {
        if let Some(at) = at {
            let since = Duration::from_millis(at);
            page.gauge(name, help).is(Seconds(Some(since)));
        }
    }
    page.gauge(
        "ferricstore_backup_failing",
        "Whether the backup's last try failed.",
    )
    .is(u8::from(standing.failing));
}
