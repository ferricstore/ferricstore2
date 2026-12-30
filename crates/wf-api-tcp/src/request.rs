//! FSNP v1 workflow request bodies (ADR-011): typed-map `FLOW.CREATE`,
//! `FLOW.CREATE_MANY` and `FLOW.COMPLETE`, and the compact `FLOW.CLAIM_DUE`,
//! `FLOW.CREATE_MANY` and `FLOW.COMPLETE_MANY` payloads. Options this server does not implement
//! are refused by name instead of being ignored. Parsing checks shape only;
//! size limits, authorization and partition placement belong to the
//! application.

mod compact;
mod compact_create;
mod compact_many;
mod handshake;
mod pipeline;
mod push;
mod term;
mod typed;
mod typed_fast;
mod typed_fast_claim;
mod typed_fast_get;
mod typed_fast_history;
mod typed_fast_mutate;
mod typed_fast_orch;
mod typed_fast_query;
mod typed_fast_spawn;
mod typed_fast_steps;
mod typed_flow;

use std::fmt;

pub(crate) use compact::{
    DirectCompleteAndClaim, DirectCompleteMany, claim_scope, complete_and_claim_direct,
    complete_many_direct,
};
pub use compact::{claim_due, complete_many};
pub use compact_create::compact_create_many;
pub(crate) use compact_create::{DirectCreateMany, compact_create_many_direct};
pub(crate) use compact_many::{
    compact_many_atomic_command, compact_many_direct, compact_value_mget,
};
pub use compact_many::{is_compact, many_options};
pub use handshake::handshake;
pub(crate) use pipeline::{
    BorrowedPipeline, BorrowedPipelineCommand, exec_body_is_flow, pipeline_borrowed, pong_borrowed,
};
pub(crate) use push::{
    PushCredit, PushSubscribe, PushUnsubscribe, push_credit, push_subscribe, push_unsubscribe,
};
pub use term::{Pipeline, PipelineCommand, options, pipeline};
pub use typed::{complete, create, create_many};
pub(crate) use typed_fast::fast_flow_command;
pub(crate) use typed_fast_claim::fast_claim;

/// A refused request body. The message is the reply text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestError {
    message: String,
    bad_request: bool,
}

impl RequestError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            bad_request: false,
        }
    }

    /// A refusal Elixir answers with status `bad_request`.
    fn bad(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            bad_request: true,
        }
    }

    /// The reply text, in the Elixir server's `ERR ...` form.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Whether Elixir answers it with status `bad_request` rather than
    /// `error`.
    #[must_use]
    pub const fn is_bad_request(&self) -> bool {
        self.bad_request
    }
}

impl fmt::Display for RequestError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for RequestError {}

/// `FLOW.CREATE_MANY`: one type, state and schedule for many Flows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateMany {
    /// Flow type.
    pub flow_type: Vec<u8>,
    /// Initial state.
    pub state: Vec<u8>,
    /// Client clock reading, if sent.
    pub now_ms: Option<i64>,
    /// First eligible time, if not immediately.
    pub run_at_ms: Option<i64>,
    /// Claim priority; 0 when absent.
    pub priority: i64,
    /// Items succeed or fail independently instead of all or nothing.
    pub independent: bool,
    /// Reply with a single `OK` when every item succeeds.
    pub ok_on_success: bool,
    /// Partition for items without their own.
    pub partition_key: Option<Vec<u8>>,
    /// The Flows, in request order.
    pub items: Vec<CreateItem>,
}

/// One Flow of a `FLOW.CREATE_MANY`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateItem {
    /// Flow id.
    pub id: Vec<u8>,
    /// Partition, if given for this item.
    pub partition_key: Option<Vec<u8>>,
    /// Payload, if any.
    pub payload: Option<Vec<u8>>,
}

/// `FLOW.CREATE` of one Flow.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Create {
    /// Flow id.
    pub id: Vec<u8>,
    /// Flow type.
    pub flow_type: Vec<u8>,
    /// Initial state.
    pub state: Vec<u8>,
    /// Client clock reading, if sent.
    pub now_ms: Option<i64>,
    /// Partition, if given.
    pub partition_key: Option<Vec<u8>>,
    /// Payload, if any.
    pub payload: Option<Vec<u8>>,
    /// First eligible time, if not immediately.
    pub run_at_ms: Option<i64>,
    /// Claim priority; 0 when absent.
    pub priority: i64,
}

/// `FLOW.COMPLETE` of one claimed Flow.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Complete {
    /// Flow id.
    pub id: Vec<u8>,
    /// Partition, if given.
    pub partition_key: Option<Vec<u8>>,
    /// Lease token from the claim.
    pub lease_token: Vec<u8>,
    /// Fencing token from the claim.
    pub fencing_token: i64,
    /// Client clock reading, if sent.
    pub now_ms: Option<i64>,
}

/// Which fields each claimed job carries in the reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaimShape {
    /// Id, partition, lease token and fencing token.
    Jobs,
    /// The job fields plus the run state.
    JobsState,
    /// The job fields plus the attributes map.
    JobsAttributes,
    /// The job fields plus run state and attributes.
    JobsStateAttributes,
}

impl ClaimShape {
    /// Whether each job carries its Flow's attributes.
    #[must_use]
    pub const fn has_attributes(self) -> bool {
        matches!(self, Self::JobsAttributes | Self::JobsStateAttributes)
    }
}

/// The partitions a claim may take Flows from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Partitions {
    /// Any partition.
    Any,
    /// One partition.
    One(Vec<u8>),
    /// Any of these partitions.
    Many(Vec<Vec<u8>>),
}

/// The partitions and states a compact claim prefers (ADR-050, ADR-066), as
/// sent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Preferred {
    /// How far apart Flows taken out of due order may fall due, if given.
    pub window_ms: Option<u64>,
    /// The partitions, best first.
    pub partitions: Vec<Vec<u8>>,
    /// The states, best first.
    pub states: Vec<Vec<u8>>,
}

/// `FLOW.CLAIM_DUE` in its compact form.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaimDue {
    /// Flow type.
    pub flow_type: Vec<u8>,
    /// Required state, if any.
    pub state: Option<Vec<u8>>,
    /// Claiming worker.
    pub worker: Vec<u8>,
    /// Lease length.
    pub lease_ms: i64,
    /// Most Flows to claim.
    pub limit: i64,
    /// How long to wait for due Flows, if at all.
    pub block_ms: Option<i64>,
    /// Also take Flows whose lease expired.
    pub reclaim_expired: bool,
    /// Share of the limit for expired leases, as sent.
    pub reclaim_ratio: i64,
    /// Only this priority, if given.
    pub priority: Option<i64>,
    /// Reply shape.
    pub shape: ClaimShape,
    /// Partitions to claim from.
    pub partitions: Partitions,
    /// Partitions and states of those to claim from first, if named.
    pub prefer: Option<Preferred>,
}

/// `FLOW.COMPLETE_MANY` in its compact form.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompleteMany {
    /// Partition for items without their own.
    pub partition_key: Option<Vec<u8>>,
    /// Client clock reading.
    pub now_ms: i64,
    /// Items succeed or fail independently.
    pub independent: bool,
    /// The client asked for terminal-local-only completion.
    pub terminal_local_only: bool,
    /// Reply with a single `OK` when every item succeeds.
    pub ok_on_success: bool,
    /// The completions, in request order.
    pub items: Vec<CompleteItem>,
}

/// One completion of a `FLOW.COMPLETE_MANY`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompleteItem {
    /// Flow id.
    pub id: Vec<u8>,
    /// Partition, if given for this item.
    pub partition_key: Option<Vec<u8>>,
    /// Lease token from the claim.
    pub lease_token: Vec<u8>,
    /// Fencing token from the claim.
    pub fencing_token: i64,
}

/// What a client asked for in `HELLO` or `STARTUP`. Other keys are
/// accepted and unused.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Startup {
    /// The client accepts compact Flow replies.
    pub compact_flow_responses: bool,
    /// Compact reply codecs the client can read, by name.
    pub codecs: Vec<Vec<u8>>,
}
