//! The queue workflow service (ADR-011).
//!
//! Batches of Flows are created, claimed and completed through one service
//! that the node owns. The service decides every record with the domain
//! reducer, makes the decision durable, and only then calls the reply.
//! Transports translate their own requests into these types and never touch
//! shard state. Partition routing matches the Elixir server.

mod error;
mod packed;
mod packed_mutate;
mod prefer;
mod route;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::flow::Term;
use super::flow::record::Include;

pub use crate::routing::{Partition, SLOTS, shard_for_slot, slot_for_tag};
pub use error::{ItemOutcome, ServiceError};
pub use packed::{
    BatchOp, BatchOutcomes, ByteSpan, CompleteAndClaimOutcome, PackedClaimedFlows,
    PackedClaimedItem, PackedCompleteFlows, PackedCompleteItem, PackedCreateFlows,
    PackedCreateItem, split_complete_and_claim,
};
pub use packed_mutate::{PackedMutationBatch, PackedMutationItem, PackedMutationKind};
pub use prefer::Preference;
pub use route::{FormatLevels, HeldBack, MemberRole, Route};

/// One Flow to create.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewFlow {
    /// Flow id.
    pub id: Vec<u8>,
    /// Partition; the auto bucket of the id when absent.
    pub partition: Option<Vec<u8>>,
    /// Payload, if any.
    pub payload: Option<Vec<u8>>,
}

/// Flows of one type and state. Each Flow succeeds or fails on its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateFlows {
    /// Flow type.
    pub flow_type: Vec<u8>,
    /// Initial state.
    pub state: Vec<u8>,
    /// First eligible time; the committed time when absent.
    pub run_at_ms: Option<u64>,
    /// Claim priority, 0 through 2.
    pub priority: u8,
    /// The Flows, in request order.
    pub flows: Vec<NewFlow>,
}

/// A claim of due Flows of one type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaimFlows {
    /// Flow type.
    pub flow_type: Vec<u8>,
    /// Allowed states; any state but `running` when empty. A claim for
    /// `running` alone takes only expired leases.
    pub states: Vec<Vec<u8>>,
    /// Claiming worker.
    pub worker: Vec<u8>,
    /// Lease length.
    pub lease_ms: u64,
    /// Most Flows to claim.
    pub limit: usize,
    /// Only this priority; higher priorities first when absent.
    pub priority: Option<u8>,
    /// Only these partitions. When absent, auto partitions only (the
    /// buckets of Flows created without one), unless `any_partition`.
    pub partitions: Option<Vec<Vec<u8>>>,
    /// Without listed partitions, claim from every partition (Elixir's
    /// `ANY`) instead of auto partitions only.
    pub any_partition: bool,
    /// Take Flows of these partitions of its scope before others (ADR-050).
    pub prefer: Option<Box<Preference>>,
    /// Also take Flows whose lease expired, with Elixir's `reclaim_ratio`
    /// (0 to 100): the percentage of the limit reclaimed before due Flows.
    /// No reclaim when absent. A claim for state `running` takes only
    /// expired leases either way.
    pub reclaim: Option<u8>,
    /// Wait for a Flow when none can be claimed: `Some(0)` waits until one
    /// arrives, `Some(ms)` at most that long, then replies with no Flows.
    /// No wait when absent.
    pub block_ms: Option<u64>,
    /// Set when the requester is gone; a waiting claim then replies with no
    /// Flows and takes nothing.
    pub cancellation: Option<Cancellation>,
    /// The client's clock; claims are decided at it when sent, as in Elixir.
    pub now_ms: Option<u64>,
    /// Reply with each claimed Flow's record, including these extras
    /// (ADR-014); jobs only when absent.
    pub records: Option<Include>,
    /// Elixir's governed-claim options as given (ADR-014 step 15).
    pub governance: ClaimGovernance,
}

/// A claim's `governance_limit_scope` and `governance_shard_id`, checked
/// against the node's shard count when the claim starts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClaimGovernance {
    /// Either option was given.
    pub given: bool,
    /// The scope, when a non-empty string.
    pub scope: Option<Vec<u8>>,
    /// The shard id, when an integer.
    pub shard: Option<i64>,
}

impl ClaimFlows {
    /// Whether a Flow in `partition` is in the claim's scope; `listed` is
    /// the parsed form of [`Self::partitions`].
    #[must_use]
    pub fn allows(&self, listed: Option<&[Partition]>, partition: &Partition) -> bool {
        match listed {
            Some(listed) => listed.contains(partition),
            None => self.any_partition || matches!(partition, Partition::Auto(_)),
        }
    }

    /// Whether the claim takes only expired leases.
    #[must_use]
    pub fn running_only(&self) -> bool {
        matches!(self.states.as_slice(), [state] if state.as_slice() == b"running")
    }
}

/// Global monotonic counter bumped whenever any [`Cancellation`] transitions
/// from uncancelled to cancelled, letting waiter boards skip quiet O(N) scans.
static CANCEL_EPOCH: AtomicU64 = AtomicU64::new(0);

/// Cancels a waiting claim; clones share one flag.
#[derive(Clone, Debug, Default)]
pub struct Cancellation(Arc<AtomicBool>);

impl Cancellation {
    /// A flag that is not set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Global monotonic counter bumped whenever any cancellation fires.
    #[must_use]
    pub fn global_epoch() -> u64 {
        CANCEL_EPOCH.load(Ordering::Acquire)
    }

    /// Sets the flag for every clone.
    pub fn cancel(&self) {
        if !self.0.swap(true, Ordering::AcqRel) {
            CANCEL_EPOCH.fetch_add(1, Ordering::Release);
        }
    }

    /// Whether any clone was cancelled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

impl PartialEq for Cancellation {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Cancellation {}

/// A claimed Flow as the client sees it.
#[derive(Clone, Debug, PartialEq)]
pub struct ClaimedFlow {
    /// Flow id.
    pub id: Vec<u8>,
    /// Partition name.
    pub partition: Vec<u8>,
    /// Lease token to present on completion.
    pub lease_token: Vec<u8>,
    /// Fencing token to present on completion.
    pub fence: u64,
    /// Logical state the Flow was claimed from.
    pub run_state: Vec<u8>,
    /// Its claim priority. No reply carries it.
    pub priority: u8,
    /// Whether it was taken from a worker whose lease ended. No reply carries
    /// it.
    pub reclaimed: bool,
    /// The claimed Flow's record, when the claim asked for records.
    pub record: Option<Term>,
}

/// One completion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompleteFlow {
    /// Flow id.
    pub id: Vec<u8>,
    /// Partition, if the client sent it; the auto bucket of the id when absent.
    pub partition: Option<Vec<u8>>,
    /// Lease token from the claim.
    pub lease_token: Vec<u8>,
    /// Fencing token from the claim.
    pub fence: u64,
    /// Result, if any.
    pub result: Option<Vec<u8>>,
}

/// Longest accepted Flow id, as in the Elixir server.
pub const MAX_FLOW_ID_BYTES: usize = 256;

/// Called exactly once, after the outcome is durable.
pub type Reply<T> = Box<dyn FnOnce(Result<T, ServiceError>) + Send>;

/// The node-owned queue workflow service.
pub trait QueueService: Send + Sync {
    /// Creates Flows; one outcome per Flow, in request order.
    fn create(&self, request: CreateFlows, reply: Reply<Vec<ItemOutcome>>);

    /// Creates Flows from a packed batch buffer; defaults to unpacking into
    /// [`Self::create`].
    fn create_many_packed(&self, request: PackedCreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        self.create(request.into_unpacked(), reply);
    }

    /// Creates Flows from a packed batch buffer without allocating a per-item
    /// outcome vector when every item succeeds.
    fn create_many_packed_fast(&self, request: PackedCreateFlows, reply: Reply<BatchOutcomes>) {
        self.create_many_packed(
            request,
            Box::new(move |result| reply(result.map(BatchOutcomes::from_vec))),
        );
    }

    /// Claims up to `limit` due Flows.
    fn claim(&self, request: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>);

    /// Claims up to `limit` due Flows into a packed reply buffer; defaults to
    /// packing the result of [`Self::claim`].
    fn claim_due_packed(&self, request: ClaimFlows, reply: Reply<PackedClaimedFlows>) {
        self.claim(
            request,
            Box::new(move |result| {
                reply(result.map(|flows| PackedClaimedFlows::from_unpacked(&flows)));
            }),
        );
    }

    /// Completes claimed Flows; one outcome per completion, in request order.
    fn complete(&self, completions: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>);

    /// Completes claimed Flows from a packed batch buffer; defaults to
    /// unpacking into [`Self::complete`].
    fn complete_many_packed(
        &self,
        completions: PackedCompleteFlows,
        reply: Reply<Vec<ItemOutcome>>,
    ) {
        self.complete(completions.into_unpacked(), reply);
    }

    /// Completes claimed Flows from a packed batch buffer without allocating a
    /// per-item outcome vector when every item succeeds.
    fn complete_many_packed_fast(
        &self,
        completions: PackedCompleteFlows,
        reply: Reply<BatchOutcomes>,
    ) {
        self.complete_many_packed(
            completions,
            Box::new(move |result| reply(result.map(BatchOutcomes::from_vec))),
        );
    }

    /// Completes a packed batch and claims replacement Flows in one coordinated
    /// turn (ADR-036); defaults to running both independently and joining.
    fn complete_and_claim_packed(
        &self,
        completions: PackedCompleteFlows,
        claim: ClaimFlows,
        reply: Reply<CompleteAndClaimOutcome>,
    ) {
        let (complete_reply, claim_reply) = split_complete_and_claim(reply);
        self.complete_many_packed_fast(completions, complete_reply);
        self.claim_due_packed(claim, claim_reply);
    }

    /// Executes an independent packed lifecycle mutation batch
    /// (`TRANSITION_MANY`, `RETRY_MANY`, `FAIL_MANY`, `CANCEL_MANY`) without
    /// allocating a per-item outcome vector when every item succeeds.
    fn mutate_many_packed_fast(&self, _batch: PackedMutationBatch, reply: Reply<BatchOutcomes>) {
        reply(Err(ServiceError::Unavailable));
    }

    /// Dispatches a burst of fast-path write batches in order, coalescing
    /// per-shard wakeups so each touched shard is woken at most once.
    fn dispatch_batch(&self, ops: &mut Vec<BatchOp>) {
        for op in ops.drain(..) {
            match op {
                BatchOp::CreatePacked { request, reply } => {
                    self.create_many_packed_fast(request, reply);
                }
                BatchOp::CompletePacked { completions, reply } => {
                    self.complete_many_packed_fast(completions, reply);
                }
                BatchOp::CompleteAndClaimPacked {
                    completions,
                    claim,
                    reply,
                } => {
                    self.complete_and_claim_packed(completions, *claim, reply);
                }
                BatchOp::MutatePacked { batch, reply } => {
                    self.mutate_many_packed_fast(batch, reply);
                }
            }
        }
    }

    /// Where a replicated node's group is led (ADR-018); `None` for a node
    /// that is not replicated.
    fn route(&self) -> Option<Route> {
        None
    }

    /// This member's role in its group's membership as it knows it, or the
    /// role it joins with before it is in it (`CLUSTER.ROLE`, ADR-020); a
    /// node without a group is its own voter.
    fn role(&self) -> MemberRole {
        MemberRole::Voter
    }

    /// Gives member `member` of this node's group `role`
    /// (`CLUSTER.PROMOTE`, `CLUSTER.DEMOTE`, ADR-020); `reply` once the
    /// change is committed. A node without a group refuses.
    fn change_role(&self, _member: u64, _role: MemberRole, reply: Reply<()>) {
        reply(Err(ServiceError::rejected(
            "ERR this node is not in a group".to_owned(),
        )));
    }

    /// The group's format level and the newest one each member reads, asked
    /// of every member now (`CLUSTER.UPGRADE STATUS`, ADR-047). A node
    /// without a group refuses.
    fn format_levels(&self, reply: Reply<FormatLevels>) {
        reply(Err(ServiceError::rejected(
            "ERR this node is not in a group".to_owned(),
        )));
    }

    /// Raises the group's format level to the newest one its members read;
    /// `reply` with the level then active, or with the members that hold it
    /// back: silent, or on an older release (`CLUSTER.UPGRADE FINALIZE`,
    /// ADR-047). Refused on a member that does not lead, and without a group.
    fn finalize_upgrade(&self, reply: Reply<Result<u16, HeldBack>>) {
        reply(Err(ServiceError::rejected(
            "ERR this node is not in a group".to_owned(),
        )));
    }
}
