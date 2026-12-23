//! One shard thread (ADR-011).
//!
//! The thread owns its [`ShardState`]. It takes every queued request at once,
//! applies them in order with one committed time, appends the resulting
//! changes to the group log, and hands the replies to the completion thread,
//! which releases them after the sync. Replies of requests that changed
//! nothing wait for this shard's latest append too, because their answer may
//! depend on earlier changes that are not durable yet. After a failed append
//! the shard refuses everything until the node restarts and replays the log.

pub(crate) mod command;
mod driver;
mod handle;
pub(crate) mod image;
pub(crate) mod inbox;
pub(crate) mod level;
mod request;
pub(crate) mod role;
pub(crate) mod sink;
pub(crate) mod state;

use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, SyncSender};

use wf_application::commands::flow::cleanup::Cleaned;
use wf_application::commands::flow::effect::Credit;
use wf_application::commands::flow::governance::{Command as GovernanceCommand, Listed, limit};
use wf_application::commands::flow::history::HistoryQuery;
use wf_application::commands::flow::info::{Read, Tally};
use wf_application::commands::flow::policy::Installed;
use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::query::eval::EncodedQuery;
use wf_application::commands::flow::record::Include;
use wf_application::commands::flow::start::RunSteps;
use wf_application::commands::flow::{FlowCommand, Term};
use wf_application::commands::queue::{
    ByteSpan, ClaimFlows, ClaimedFlow, CompleteFlow, NewFlow, PackedClaimedFlows,
    PackedCompleteItem, PackedCreateItem, PackedMutationItem, PackedMutationKind, Partition,
    ServiceError,
};
use wf_ports::consensus::log::{CommittedProposal, EntryBytes};

use super::completer::{OutcomeDone, ShardOutcomes};
use super::waiters::Waiters;
use command::Logged;
use role::Role;
use sink::Sink;
use state::{Peeked, credit::CreditPool, tally::Counted};

pub(crate) use driver::{ShardSummary, TYPE_BUCKETS, TypeMask, run};
pub(crate) use inbox::{ShardInbox, ShardSender};

/// Items carried by a [`Request::CreatePacked`] request: either per-item
/// `(position, item, partition)` triples from a multi-shard split, or a whole
/// single-partition batch moved directly without cloning the partition per item.
pub(crate) enum PackedCreateItems {
    PerItem(Vec<(usize, PackedCreateItem, Partition)>),
    Shared(Partition, Vec<PackedCreateItem>),
}

impl PackedCreateItems {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::PerItem(items) => items.len(),
            Self::Shared(_, items) => items.len(),
        }
    }
}

/// Items carried by a [`Request::CompletePacked`] request.
pub(crate) enum PackedCompleteItems {
    PerItem(Vec<(usize, PackedCompleteItem, Partition)>),
    Shared(Partition, Vec<PackedCompleteItem>),
}

impl PackedCompleteItems {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::PerItem(items) => items.len(),
            Self::Shared(_, items) => items.len(),
        }
    }
}

/// Items carried by a [`Request::MutatePacked`] request.
pub(crate) enum PackedMutationItems {
    PerItem(Vec<(usize, PackedMutationItem, Partition)>),
    Shared(Partition, Vec<PackedMutationItem>),
}

impl PackedMutationItems {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::PerItem(items) => items.len(),
            Self::Shared(_, items) => items.len(),
        }
    }
}

/// Completion callback for a fused same-shard `FLOW.COMPLETE_AND_CLAIM`.
pub(crate) type CompleteAndClaimDone =
    Box<dyn FnOnce(Result<(ShardOutcomes, PackedClaimedFlows), ServiceError>) + Send>;

/// Boxed payload for [`Request::CompleteAndClaimPacked`], keeping
/// `size_of::<Request>()` small on the shard inbox.
pub(crate) struct CompleteAndClaimPackedRequest {
    pub(crate) data: Arc<[u8]>,
    pub(crate) items: PackedCompleteItems,
    pub(crate) claim: Arc<ClaimFlows>,
    pub(crate) claim_limit: usize,
    pub(crate) claim_partitions: Option<Arc<[Partition]>>,
    pub(crate) done: CompleteAndClaimDone,
}

/// Boxed payload of [`Request::MutatePacked`], keeping `size_of::<Request>()`
/// small on the shard inbox.
pub(crate) struct MutatePackedRequest {
    pub(crate) kind: PackedMutationKind,
    pub(crate) data: Arc<[u8]>,
    pub(crate) from_state: Option<ByteSpan>,
    pub(crate) to_state: Option<ByteSpan>,
    pub(crate) run_at_ms: Option<u64>,
    pub(crate) now_ms: Option<u64>,
    pub(crate) items: PackedMutationItems,
    pub(crate) done: OutcomeDone,
}

/// Called once with the request's result after it is durable.
pub(crate) type Done<T> = Box<dyn FnOnce(Result<T, ServiceError>) + Send>;

/// One shard's slice of committed Raft proposals to replay on a follower:
/// moves `Logged::decode` off the single Raft apply thread onto shards in
/// parallel and eliminates cross-thread frees of decoded `Vec<u8>`s.
pub(crate) enum ReplayItem {
    /// A whole framed proposal (`[u32_be len][record]...`) whose records all
    /// belong to this shard, sharing the entry's allocation without copying.
    WholeProposal(CommittedProposal),
    /// A single raw record sliced from a shared proposal (zero-copy).
    RawSlice(EntryBytes),
    /// A multi-shard or special change already decoded and routed (`Expire`/`Group`/`Run`).
    Decoded(Logged),
}

/// Internal fast-path running-limit request bypassing `Term::Map` view
/// allocation and supporting multi-shard batched releases.
pub(crate) enum LimitOp {
    Spend {
        command: Box<limit::Command>,
        done: Done<limit::SpendFast>,
    },
    Lease {
        command: Box<limit::Command>,
        done: Done<(u64, u64)>,
    },
    ReleaseBatch {
        scope: Vec<u8>,
        batches: Vec<(u64, Vec<Vec<u8>>)>,
        done: Done<u64>,
    },
}

/// Work for one shard.
pub(crate) enum Request {
    /// Create Flows of one type and state; items keep their request position.
    Create {
        flow_type: Arc<[u8]>,
        state: Arc<[u8]>,
        run_at_ms: Option<u64>,
        priority: u8,
        items: Vec<(usize, NewFlow, Partition)>,
        done: OutcomeDone,
    },
    /// Create Flows from a shared packed slab; zero per-item `Vec<u8>` allocs.
    CreatePacked {
        data: Arc<[u8]>,
        flow_type: ByteSpan,
        state: ByteSpan,
        run_at_ms: Option<u64>,
        priority: u8,
        items: PackedCreateItems,
        done: OutcomeDone,
    },
    /// Claim up to `limit` due Flows from this shard.
    Claim {
        request: Arc<ClaimFlows>,
        limit: usize,
        partitions: Option<Arc<[Partition]>>,
        /// A governed claim's credits, one per Flow taken (ADR-014 step 15).
        credits: Option<Arc<CreditPool>>,
        done: Done<Vec<ClaimedFlow>>,
    },
    /// Claim up to `limit` due Flows directly into a packed reply slab,
    /// optionally drawing running-limit credits from `credits`.
    ClaimPacked {
        request: Arc<ClaimFlows>,
        limit: usize,
        partitions: Option<Arc<[Partition]>>,
        credits: Option<Arc<CreditPool>>,
        done: Done<PackedClaimedFlows>,
    },
    /// Count what a claim could take now; answered at once, not after a sync.
    Peek {
        request: Arc<ClaimFlows>,
        limit: usize,
        partitions: Option<Arc<[Partition]>>,
        done: Box<dyn FnOnce(Peeked) + Send>,
    },
    /// How long its longest waiting Flow has been due, in ms (ADR-051).
    OldestDue { done: Box<dyn FnOnce(u64) + Send> },
    /// Encode this shard's records for a snapshot and log its marker; the
    /// image, with the stubs made since the last capture, is handed over
    /// once the marker is durable. `snapshot` is the snapshot's id and the
    /// last snapshot written, `oldest` the hour of the oldest stub file that
    /// exists (ADR-021).
    Capture {
        snapshot: (u64, Option<u64>),
        oldest: u64,
        done: Done<state::Captured>,
    },
    /// Complete Flows; items keep their request position.
    Complete {
        items: Vec<(usize, CompleteFlow, Partition)>,
        done: OutcomeDone,
    },
    /// Complete Flows from a shared packed slab; zero per-item `Vec<u8>` allocs.
    CompletePacked {
        data: Arc<[u8]>,
        items: PackedCompleteItems,
        done: OutcomeDone,
    },
    /// Fused ungoverned same-shard `FLOW.COMPLETE_AND_CLAIM`: completes `items`
    /// and immediately claims up to `claim_limit` Flows in one shard turn.
    CompleteAndClaimPacked(Box<CompleteAndClaimPackedRequest>),
    /// Independent compact mutations (`Transition`, `Retry`, `Fail`, `Cancel`)
    /// from a shared packed slab; zero per-item `Term`/`Mutation` allocs.
    MutatePacked(Box<MutatePackedRequest>),
    /// A batch's creates on this shard, decided in `unit`s (audit gaps G2
    /// and G27).
    CreateBatch {
        items: state::CreateItems,
        unit: state::Unit,
        done: Done<state::BatchReplies>,
    },
    /// A batch's mutations on this shard, decided in `unit`s (G26-G28).
    FlowBatch {
        items: state::BatchItems,
        unit: state::Unit,
        done: Done<state::BatchReplies>,
    },
    /// Step chains for new Flows; outcomes are by request position.
    RunSteps {
        spec: Arc<RunSteps>,
        items: Vec<(usize, Vec<u8>, Partition)>,
        done: Done<Vec<(usize, Result<Term, ServiceError>)>>,
    },
    /// Values by reference; replies are by request position.
    ValueRead {
        refs: Vec<(usize, Vec<u8>)>,
        max_bytes: u64,
        done: Done<Vec<(usize, Term)>>,
    },
    /// `FLOW.RETENTION_CLEANUP` on this shard, up to `limit` Flows.
    Cleanup {
        now_ms: Option<u64>,
        limit: u64,
        done: Done<Cleaned>,
    },
    /// A policy command (ADR-014 step 9): a set or get on shard 0, or a
    /// copy of shard 0's durable set on another shard.
    Policy {
        command: state::PolicyCommand,
        done: Done<state::PolicyReply>,
    },
    /// Raises the group's format level to this one, on shard 0 (ADR-047).
    Raise { level: u16, done: Done<()> },
    /// A change to the users on shard 0 (ADR-030).
    User {
        change: state::UserChange,
        done: Done<Term>,
    },
    /// A schedule operation (ADR-014 step 13).
    Schedule {
        op: state::ScheduleOp,
        done: Done<state::ScheduleReply>,
    },
    /// This shard's part of a count or discovery read (ADR-014 step 11).
    Read { read: Arc<Read>, done: Done<Tally> },
    /// This shard's part of a governance listing (ADR-014 step 15).
    GovernanceList {
        command: Arc<GovernanceCommand>,
        done: Done<Listed>,
    },
    /// Zero-`Term` `FLOW.GET` returning pre-encoded FSNP typed-map bytes (Wave 10C).
    GetEncoded {
        id: Vec<u8>,
        include: Include,
        partition: Partition,
        done: Done<Option<Arc<[u8]>>>,
    },
    /// Zero-`Term` `FLOW.HISTORY` returning pre-encoded FSNP typed-list bytes (Wave 11F).
    HistoryEncoded {
        query: Box<HistoryQuery>,
        partition: Partition,
        done: Done<Arc<[u8]>>,
    },
    /// Zero-`Term` `FLOW.QUERY` returning compact `0xA0` or typed wire bytes (Wave 10F).
    QueryEncoded {
        query: Box<Query>,
        partition: Partition,
        compact: bool,
        done: Done<EncodedQuery>,
    },
    /// Internal fast-path limit spend, lease, or batched multi-shard release.
    Limit(LimitOp),
    /// Any other Flow command, for the Flow in `partition` (ADR-014).
    Flow {
        command: Box<FlowCommand>,
        partition: Partition,
        done: Done<Term>,
    },
    /// A follower decodes and applies the leader's committed proposals in
    /// parallel on shard threads (ADR-018).
    Replay {
        items: Vec<ReplayItem>,
        done: Done<()>,
    },
    /// The shard serves as the leader's, with shard 0's policies.
    Live {
        policies: Vec<Arc<Installed>>,
        done: Done<()>,
    },
    /// The shard follows again.
    Quiet { done: Done<()> },
    /// The policies this shard holds.
    Policies { done: Done<Vec<Arc<Installed>>> },
    /// This shard as a portable image, for a group snapshot (phase 3): once
    /// `gate` opens, its blocks go to `blocks` (`image::blocks`), the shard
    /// waiting while the snapshot writer catches up.
    Export {
        blocks: SyncSender<state::Exported>,
        gate: Receiver<()>,
        /// Told the format level the shard holds, before its blocks.
        level: Sender<u16>,
        done: Done<()>,
    },
    /// Replace this shard with the one an installed snapshot's blocks
    /// carry, as they are read, once they end in a commit.
    Install {
        blocks: Receiver<Part>,
        /// The format level the snapshot carries.
        level: u16,
        done: Done<()>,
    },
    /// Forgets tracked snapshot parts after a group snapshot failed before
    /// finishing so the next export rewrites finished Flows cleanly (ADR-022).
    ForgetParts,
    /// Verifies every cold file reference held by this shard (ADR-049).
    VerifyCold { done: Done<u64> },
}

/// What an installing shard reads: a block of its image, then the commit
/// that lets the image replace it (sent once the whole snapshot was read
/// and checked).
pub(crate) enum Part {
    Block(Vec<u8>),
    Commit,
}

/// The thread's connections to the rest of the node.
pub(crate) struct Links {
    /// This shard's index, named in its snapshot markers.
    pub(crate) index: u16,
    /// Where the shard's rounds go (ADR-018).
    pub(crate) sink: Sink,
    /// Whether the shard decides client requests (ADR-018).
    pub(crate) role: Role,
    /// Cache-line-aligned routing/claim/admission counters published by this shard.
    pub(crate) summary: Arc<ShardSummary>,
    /// What the shard did since the node opened (ADR-051).
    pub(crate) counted: Arc<Counted>,
    pub(crate) waiters: Waiters,
    /// Delivers the credits of Flows that left `running` (ADR-014 step 15).
    pub(crate) release: Releases,
    /// Wakes the queued schedules of targets that finished (audit G47).
    pub(crate) wake: Wakes,
    /// Renews a governed Flow's credit lease before its lease is extended
    /// (audit G54).
    pub(crate) renew: RenewFirst,
}

/// Delivers limit credits for release.
pub(crate) type Releases = Arc<dyn Fn(Vec<Credit>) + Send + Sync>;

/// Renews a credit lease, then sends the extension it holds back to its
/// Flow's shard, or answers the extension with the renewal's refusal.
pub(crate) type RenewFirst =
    Arc<dyn Fn(state::credit::Renewal, Box<FlowCommand>, Partition, Done<Term>) + Send + Sync>;

/// Delivers finished targets' schedules to wake.
pub(crate) type Wakes = Arc<dyn Fn(Vec<state::schedule::Wake>) + Send + Sync>;
