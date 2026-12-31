//! One shard's records and claim index (ADR-011).
//!
//! Every change goes through the domain reducer. [`ShardState::apply`] is
//! the only mutation path, used both live and when replaying the log, so the
//! rebuilt state matches the state that was acknowledged. Claim selection
//! uses this shard's own due index; the reducer then decides each named
//! claim. Records that are scheduled, unleased and not terminal are in the
//! due index by due time; leased running records are in it under state
//! `running` by lease deadline, for reclaim (ADR-013). Terminal records are
//! kept until their retention ends, then removed by a logged sweep.

pub(crate) mod archive;
mod attr_index;
mod batch;
mod capture;
mod catalog;
mod changed;
mod children;
mod claim;
pub(crate) mod cold;
mod create_many;
pub(crate) mod credit;
mod effect;
pub(crate) mod events;
mod export;
mod fast;
mod fifo;
mod flow;
mod fork;
mod freed;
mod governance;
#[cfg(test)]
mod hash_tests;
mod hold;
mod index;
mod install;
mod kept;
mod key;
mod level;
pub(crate) mod lost;
mod mutate;
mod ordered;
mod packs;
mod placed;
mod places;
mod policy;
mod preferred;
mod query;
mod readable;
mod records;
mod removals;
mod retention;
mod rewind;
pub(crate) mod schedule;
mod signal;
mod size;
mod steps;
mod store;
pub(crate) mod tally;
mod timeout;
mod upkeep;
mod users;
mod value;

pub(crate) use batch::{BatchItems, BatchReplies, Unit};
pub(crate) use capture::{Captured, Piece};
pub(crate) use claim::{Peeked, Ranking};
pub(crate) use create_many::CreateItems;
pub(crate) use export::Exported;
pub(crate) use key::{Key, KeyHash, Map, Parts, flow_key, flow_key_hashed};
pub(crate) use mutate::PackedMutationSpec;
pub(crate) use packs::PackChange;
pub(crate) use policy::{PolicyCommand, PolicyReply};
pub(crate) use schedule::{ScheduleOp, ScheduleReply};
pub(crate) use users::{LoginChange, Revoked, UserChange};
pub(crate) use value::Unread;

use std::collections::BTreeMap;
use std::sync::Arc;

use cold::names::{Names, Partitions};
use events::History;
use wf_application::commands::flow::history::{self, LastLists};
use wf_application::commands::flow::{
    governance::{Kind, limit},
    policy::Installed,
    record::FlowMeta,
};
use wf_application::commands::queue::{MAX_FLOW_ID_BYTES, Partition, ServiceError};
use wf_domain::workflow::WorkflowRecord;

use super::command::Logged;

/// The physical state of leased records.
const RUNNING: &[u8] = b"running";

struct Entry {
    record: WorkflowRecord,
    priority: u8,
    type_id: u32,
    state_id: u32,
    part_id: u32,
    sequence: u64,
    /// Fields beyond the lifecycle record; `None` for a Flow made by the
    /// queue fast path, which has the defaults (ADR-014).
    meta: Option<Box<FlowMeta>>,
    /// One event per record version, oldest first (ADR-014).
    history: History,
}

impl Entry {
    /// The most events its history keeps.
    fn history_cap(&self) -> u64 {
        let meta = self.meta.as_deref();
        meta.map_or_else(history::default_cap, |meta| meta.history_max_events)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct QueueKey {
    pub(super) type_id: u32,
    pub(super) state_id: u32,
    pub(super) priority: u8,
}

/// Records of one shard and their due index.
pub(crate) struct ShardState {
    /// Hot Flows boxed, so the table moves pointers when it grows or a
    /// change takes a Flow out (ADR-015); finished ones on disk (ADR-016),
    /// apart from those in memory (ADR-025).
    records: records::Table,
    /// Due time and creation sequence to record key, per queue.
    queues: Map<QueueKey, claim::Due>,
    /// The queued Flows of the partitions claims prefer (ADR-050).
    preferred: preferred::Preferred,
    /// Interned type and state names shared by hot entries, stubs, queues,
    /// and catalog keys.
    names: Names,
    /// Interned partitions for integer-keyed catalog buckets.
    partitions: Partitions,
    /// When each finished Flow goes, and those that wait for the archive
    /// (ADR-068).
    removals: removals::Removals,
    retention_ms: u64,
    next_sequence: u64,
    ready: u64,
    /// Due-indexed Flows by claim priority 0 to 2 (audit gap G25).
    ready_by_priority: [u64; 3],
    leased: u64,
    /// Leased running Flows by `(type_id, part_id)` for O(1) `FLOW.INFO`.
    leased_by_bucket: Map<(u32, u32), u64>,
    /// Per-`flow_type` 64-bucket due/leased counters and cached bitmasks.
    type_buckets: index::TypeBucketCounts,
    /// Shared values by reference (ADR-014 step 5).
    shared: Map<Vec<u8>, value::Shared>,
    /// References Flows hold to values they do not own (audit gap G10).
    held: value::Held,
    /// Governance records by kind and name, stored (ADR-014 step 15).
    governance: BTreeMap<(Kind, Vec<u8>), Vec<u8>>,
    /// Parsed in-memory cache of [`Kind::Limit`] owners by scope, eliminating
    /// per-op decode/clone churn; invalidated on restore/removal.
    limit_owners: Map<Vec<u8>, limit::Owner>,
    /// Scopes whose cached `limit_owners` entry is ahead of `self.governance`
    /// after compact limit delta WAL writes; flushed lazily before snapshots
    /// and governance listings.
    dirty_limits: std::collections::HashSet<Vec<u8>>,
    /// The node-wide view of the users and active flag, on shard 0 (ADR-030).
    users: Option<Arc<wf_application::authorization::Users>>,
    /// What it knows of the archive (ADR-068).
    archive: packs::Known,
    /// Credits of Flows that left `running`, to release (ADR-014 step 15).
    credit_releases: Vec<wf_application::commands::flow::effect::Credit>,
    /// Schedules whose targets finished this round, to wake (audit G47).
    schedule_wakes: Vec<schedule::Wake>,
    /// Named partitions by hash tag, to find a Flow from a value reference;
    /// rebuilt on a miss when Flows were added since (`tags_at`).
    tags: Map<String, Partition>,
    tags_at: u64,
    /// The lists of values its events made last.
    lists: LastLists,
    /// Whether changes are live; replay re-applies logged parent changes
    /// instead of queueing child events.
    live: bool,
    /// Whether the node is on hold (ADR-049).
    on_hold: bool,
    /// Whether an install left the shard without its Flows (ADR-054).
    contents: install::Contents,
    /// Child events waiting for this round to settle them.
    child_events: Vec<children::ChildEvent>,
    /// Parents that closed or that children changed this round, whose
    /// groups may cancel running children.
    closing: Vec<Key>,
    /// Flow type policies by type (ADR-014 step 9).
    policies: Map<Vec<u8>, Arc<Installed>>,
    /// The format level (ADR-047).
    level: super::level::Level,
    /// Whether any installed policy configures a FIFO state (`Mode::Fifo`).
    has_fifo_policy: bool,
    /// FIFO lanes and round-staged arrivals (step 9b, Wave 10B).
    lanes: fifo::Lanes,
    freed: freed::FreedLog,
    /// When `note_lost` last scanned ended leases (throttle clock, separate
    /// from how far it got, `index::Looked`).
    lost_checked_at: u64,
    /// The places of lost Flows given back.
    places: places::Places,
    /// Deadlines of live Flows with an active-time limit and next sweep time.
    deadlines: BTreeMap<(u64, u64), Key>,
    timeouts_due: u64,
    /// Every Flow by type, state and partition (ADR-014 step 11).
    catalog: catalog::Catalog,
    /// Opt-in inverted index for `policy.indexed_attributes`.
    attr_index: attr_index::AttrIndex,
    /// The key of the query cursors this shard issues (step 12).
    cursor_key: [u8; 32],
    /// Finished Flows' cold files (ADR-016).
    cold: cold::Cold,
    /// The Flows to look through for old values that nothing names (ADR-069).
    old: kept::unnamed::Old,
    /// The most bytes a command's change may take in the log (ADR-055).
    largest: usize,
    /// Reusable per-claim candidate buffer, shrunk on index pruning.
    claim_scratch: Vec<claim::Candidate>,
    /// Reusable lease-token formatting buffer for packed claims.
    token_scratch: Vec<u8>,
    /// What idle upkeep remembers: when it last compacted and pruned.
    upkeep: upkeep::Upkeep,
    /// What it did and has not published (ADR-051).
    pub(super) tally: tally::Tally,
}

fn valid_id(id: &[u8]) -> Result<(), ServiceError> {
    if id.is_empty() || id.len() > MAX_FLOW_ID_BYTES {
        Err(ServiceError::InvalidId)
    } else {
        Ok(())
    }
}

impl ShardState {
    /// An empty shard that keeps terminal records for `retention_ms`, on
    /// disk in `cold` (ADR-016).
    pub(crate) fn new(retention_ms: u64, cold: cold::Handles) -> Self {
        Self {
            records: records::Table::default(),
            queues: Map::default(),
            preferred: preferred::Preferred::default(),
            names: Names::default(),
            partitions: Partitions::default(),
            removals: removals::Removals::default(),
            archive: packs::Known::default(),
            retention_ms,
            next_sequence: 0,
            ready: 0,
            ready_by_priority: [0; 3],
            leased: 0,
            leased_by_bucket: Map::default(),
            type_buckets: index::TypeBucketCounts::default(),
            shared: Map::default(),
            held: value::Held::default(),
            governance: BTreeMap::new(),
            limit_owners: Map::default(),
            dirty_limits: std::collections::HashSet::new(),
            users: None,
            credit_releases: Vec::new(),
            schedule_wakes: Vec::new(),
            tags: Map::default(),
            tags_at: 0,
            lists: LastLists::default(),
            live: false,
            on_hold: false,
            contents: install::Contents::Whole,
            child_events: Vec::new(),
            closing: Vec::new(),
            policies: Map::default(),
            level: super::level::Level::of(super::level::Active::alone()),
            has_fifo_policy: false,
            lanes: Map::default(),
            freed: freed::FreedLog::default(),
            lost_checked_at: 0,
            old: kept::unnamed::Old::default(),
            places: places::Places::default(),
            deadlines: BTreeMap::new(),
            timeouts_due: 0,
            catalog: catalog::Catalog::default(),
            attr_index: attr_index::AttrIndex::default(),
            cursor_key: query::cursor_key(),
            cold: cold::Cold::new(cold),
            largest: usize::MAX,
            claim_scratch: Vec::new(),
            token_scratch: Vec::new(),
            upkeep: upkeep::Upkeep::default(),
            tally: tally::Tally::default(),
        }
    }

    /// Bytes of payloads in memory.
    #[cfg(test)]
    pub(crate) fn payloads_held(&self) -> usize {
        let held = self.records.in_memory().filter_map(|(_, entry)| {
            let payload = entry.record.payload()?;
            payload.bytes().map(<[u8]>::len)
        });
        held.sum()
    }

    /// Starts live operation once replay is done.
    pub(crate) fn go_live(&mut self) {
        self.live = true;
        self.free_after_replay();
    }

    /// Stops deciding changes of its own: a follower applies its leader's
    /// (ADR-018), so pending child events and credit releases are dropped.
    pub(crate) fn go_quiet(&mut self) {
        self.live = false;
        self.follow();
        self.preferred.clear();
        self.type_buckets.looked = index::Looked::default();
        self.lost_checked_at = 0;
        self.places = places::Places::default();
        self.child_events.clear();
        self.closing.clear();
        self.credit_releases.clear();
        self.schedule_wakes.clear();
    }

    /// Records in the due index, claimable now or later.
    pub(crate) const fn ready(&self) -> u64 {
        self.ready
    }

    /// Due-indexed Flows by claim priority 0 to 2.
    pub(crate) const fn ready_by_priority(&self) -> [u64; 3] {
        self.ready_by_priority
    }

    /// The earliest lease deadline of a running Flow, `u64::MAX` with none.
    pub(crate) fn earliest_lease(&self) -> u64 {
        self.type_buckets.earliest_lease()
    }

    /// Leased running records, reclaimable once their lease expires.
    pub(crate) const fn leased(&self) -> u64 {
        self.leased
    }
}
