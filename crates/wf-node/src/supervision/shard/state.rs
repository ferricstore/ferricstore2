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

mod attr_index;
mod batch;
mod capture;
mod catalog;
mod children;
mod claim;
mod cold;
mod create_many;
pub(crate) mod credit;
mod effect;
pub(crate) mod events;
mod export;
mod fast;
mod fifo;
mod flow;
mod fork;
mod governance;
mod index;
mod kept;
mod key;
mod mutate;
mod ordered;
mod placed;
mod policy;
mod query;
mod records;
mod retention;
mod rewind;
pub(crate) mod schedule;
mod signal;
mod steps;
mod store;
mod timeout;
mod users;
mod value;

pub(crate) use batch::{BatchItems, BatchReplies, Unit};
pub(crate) use capture::Captured;
pub(crate) use claim::Peeked;
pub(crate) use create_many::CreateItems;
pub(crate) use export::Exported;
pub(crate) use key::{Key, Map, Parts, flow_key};
pub(crate) use mutate::PackedMutationSpec;
pub(crate) use policy::{PolicyCommand, PolicyReply};
pub(crate) use schedule::{ScheduleOp, ScheduleReply};
pub(crate) use users::UserChange;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use cold::names::{Names, Partitions, STATE_RUNNING};
use events::History;
use wf_application::commands::flow::{governance::Kind, policy::Installed, record::FlowMeta};
use wf_application::commands::queue::{MAX_FLOW_ID_BYTES, Partition, ServiceError};
use wf_domain::workflow::{Outcome, WorkflowRecord};

use super::command::Logged;
use super::image;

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
    /// Interned type and state names shared by hot entries, stubs, queues,
    /// and catalog keys.
    names: Names,
    /// Interned partitions for integer-keyed catalog buckets.
    partitions: Partitions,
    /// Removal time and creation sequence to key, for terminal records,
    /// in full chunks (ADR-026).
    expiries: ordered::Ordered<(u64, u64), Key>,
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
    /// The node-wide view of the users and active flag, on shard 0 (ADR-030).
    users: Option<(Arc<wf_application::authorization::Users>, Arc<AtomicBool>)>,
    /// Credits of Flows that left `running`, to release (ADR-014 step 15).
    credit_releases: Vec<wf_application::commands::flow::effect::Credit>,
    /// Schedules whose targets finished this round, to wake (audit G47).
    schedule_wakes: Vec<schedule::Wake>,
    /// Named partitions by hash tag, to find a Flow from a value reference;
    /// rebuilt on a miss when Flows were added since (`tags_at`).
    tags: Map<String, Partition>,
    tags_at: u64,
    /// Whether changes are live; replay re-applies logged parent changes
    /// instead of queueing child events.
    live: bool,
    /// Child events waiting for this round to settle them.
    child_events: Vec<children::ChildEvent>,
    /// Parents that closed or that children changed this round, whose
    /// groups may cancel running children.
    closing: Vec<Key>,
    /// Flow type policies by type (ADR-014 step 9).
    policies: Map<Vec<u8>, Arc<Installed>>,
    /// FIFO lanes, and the queues of lanes freed this round (step 9b).
    lanes: fifo::Lanes,
    freed: Vec<super::super::waiters::Arrival>,
    /// Deadlines of live Flows with an active-time limit, and when the
    /// periodic timeout sweep runs next (0 until the first round).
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
    /// Reusable per-claim candidate buffer, shrunk on index pruning.
    claim_scratch: Vec<claim::Candidate>,
    /// Reusable lease-token formatting buffer for packed claims.
    token_scratch: Vec<u8>,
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
            names: Names::default(),
            partitions: Partitions::default(),
            expiries: ordered::Ordered::default(),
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
            users: None,
            credit_releases: Vec::new(),
            schedule_wakes: Vec::new(),
            tags: Map::default(),
            tags_at: 0,
            live: false,
            child_events: Vec::new(),
            closing: Vec::new(),
            policies: Map::default(),
            lanes: Map::default(),
            freed: Vec::new(),
            deadlines: BTreeMap::new(),
            timeouts_due: 0,
            catalog: catalog::Catalog::default(),
            attr_index: attr_index::AttrIndex::default(),
            cursor_key: query::cursor_key(),
            cold: cold::Cold::new(cold),
            claim_scratch: Vec::new(),
            token_scratch: Vec::new(),
        }
    }

    /// Starts live operation once replay is done.
    pub(crate) fn go_live(&mut self) {
        self.live = true;
    }

    /// Stops deciding changes of its own: a follower applies its leader's
    /// (ADR-018), so pending child events and credit releases are dropped.
    pub(crate) fn go_quiet(&mut self) {
        self.live = false;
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
        if self.leased == 0 {
            return u64::MAX;
        }
        self.queues
            .iter()
            .filter(|(queue, _)| queue.state_id == STATE_RUNNING)
            .filter_map(|(_, due)| due.first_key_value().map(|((deadline, _), _)| *deadline))
            .min()
            .unwrap_or(u64::MAX)
    }

    /// Leased running records, reclaimable once their lease expires.
    pub(crate) const fn leased(&self) -> u64 {
        self.leased
    }

    /// Applies a change that stores state as logged instead of deciding it:
    /// a sweep, a marker, a shared value or an after-image. `None` for a
    /// change the reducer decides.
    fn apply_stored(&mut self, logged: &Logged) -> Option<Result<Outcome, ServiceError>> {
        Some(match logged {
            Logged::Expire { keys, .. } => Ok(self.expire(keys)),
            Logged::Shared {
                partition,
                reference,
                bytes,
                expires_at,
            } => {
                self.store_shared(
                    partition.clone(),
                    reference.clone(),
                    bytes.clone(),
                    *expires_at,
                );
                Ok(Outcome::Changed)
            }
            Logged::Put { image: bytes, .. } => match image::decode_one_with(
                bytes,
                Some(&|key, slot| self.current_value(key, slot)),
            ) {
                Some(restored) => {
                    // An after-image carries the events its change appended
                    // and the value versions it kept.
                    self.put_logged(
                        flow_key(restored.partition, restored.id),
                        (
                            restored.record,
                            restored.priority,
                            restored.meta.map(Box::new),
                        ),
                        &restored.history.unwrap_or_default(),
                    );
                    Ok(Outcome::Changed)
                }
                None => Err(ServiceError::Unavailable),
            },
            Logged::Policy {
                flow_type,
                generation,
                policy,
            } => self
                .restore_policy(flow_type, *generation, policy)
                .map(|()| Outcome::Changed),
            Logged::Governance {
                kind, name, value, ..
            } => self.restore_governance(*kind, name, value.clone()),
            // A marker changes no record; replay handles it before apply.
            Logged::Marker { .. } => Ok(Outcome::NotEligible),
            Logged::Group(changes) => changes
                .iter()
                .map(|change| self.apply(change))
                .find(Result::is_err)
                .unwrap_or(Ok(Outcome::Changed)),
            Logged::Raw(bytes) => match Logged::decode(bytes) {
                Some(decoded) => self.apply(&decoded),
                None => Err(ServiceError::Unavailable),
            },
            Logged::Create { .. }
            | Logged::Claim { .. }
            | Logged::Complete { .. }
            | Logged::Delta(_) => return None,
        })
    }

    /// Applies one change through the reducer and stores its write.
    pub(crate) fn apply(&mut self, logged: &Logged) -> Result<Outcome, ServiceError> {
        if let Some(applied) = self.apply_stored(logged) {
            return applied;
        }
        match logged {
            Logged::Create {
                now,
                partition,
                id,
                flow_type,
                state,
                run_at,
                payload,
                priority,
            } => self.apply_create_direct(
                store::CreateArgs {
                    now: *now,
                    partition: partition.clone(),
                    id: id.clone(),
                    flow_type,
                    state,
                    run_at: *run_at,
                    payload: payload.clone(),
                    priority: *priority,
                },
                None,
            ),
            Logged::Claim {
                now,
                partition,
                id,
                expected_state,
                worker,
                token,
                lease_ms,
                reclaim,
            } => self.apply_claim_direct(store::ClaimArgs {
                slot: None,
                now: *now,
                partition,
                id,
                expected_state,
                worker,
                token,
                lease_ms: *lease_ms,
                reclaim: *reclaim,
            }),
            Logged::Complete {
                now,
                partition,
                id,
                token,
                fence,
                result,
            } => self.apply_complete_direct(
                store::CompleteArgs {
                    now: *now,
                    partition,
                    id,
                    token,
                    fence: *fence,
                    result: result.clone(),
                },
                None,
            ),
            Logged::Delta(delta) => self.apply_delta(delta),
            _ => Ok(Outcome::NotEligible),
        }
    }
}
