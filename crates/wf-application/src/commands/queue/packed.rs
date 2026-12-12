//! Packed zero-per-item-allocation batch types for the queue fast path.

mod claimed;
#[cfg(test)]
mod tests;

use std::sync::{Arc, Mutex, PoisonError};

pub use claimed::{PackedClaimedFlows, PackedClaimedItem};

use super::packed_mutate::PackedMutationBatch;
use super::{ClaimFlows, CompleteFlow, CreateFlows, ItemOutcome, NewFlow, Reply, ServiceError};

/// Outcome of one fused `FLOW.COMPLETE_AND_CLAIM` call (ADR-036): completion
/// and claim outcomes are kept independent so neither side's durable work is
/// lost when the other fails.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompleteAndClaimOutcome {
    /// Outcome of completing the submitted batch.
    pub completed: Result<BatchOutcomes, ServiceError>,
    /// Outcome of claiming replacement Flows.
    pub claimed: Result<PackedClaimedFlows, ServiceError>,
}

/// One fast-path write batch queued inside a pipelined dispatch burst.
pub enum BatchOp {
    /// Packed `FLOW.CREATE_MANY`.
    CreatePacked {
        /// Packed create batch.
        request: PackedCreateFlows,
        /// Reply callback.
        reply: Reply<BatchOutcomes>,
    },
    /// Packed `FLOW.COMPLETE_MANY`.
    CompletePacked {
        /// Packed completion batch.
        completions: PackedCompleteFlows,
        /// Reply callback.
        reply: Reply<BatchOutcomes>,
    },
    /// Packed `FLOW.COMPLETE_AND_CLAIM` (ADR-036).
    CompleteAndClaimPacked {
        /// Packed completion batch.
        completions: PackedCompleteFlows,
        /// Replacement claim specification.
        claim: Box<ClaimFlows>,
        /// Reply callback.
        reply: Reply<CompleteAndClaimOutcome>,
    },
    /// Packed independent `FLOW.{TRANSITION,RETRY,FAIL,CANCEL}_MANY`.
    MutatePacked {
        /// Packed mutation batch.
        batch: PackedMutationBatch,
        /// Reply callback.
        reply: Reply<BatchOutcomes>,
    },
}

struct JoinedCompleteClaim {
    completed: Option<Result<BatchOutcomes, ServiceError>>,
    claimed: Option<Result<PackedClaimedFlows, ServiceError>>,
    reply: Option<Reply<CompleteAndClaimOutcome>>,
}

/// Splits one [`Reply<CompleteAndClaimOutcome>`] into independent completion
/// and claim callbacks that deliver the combined outcome once both settle.
pub fn split_complete_and_claim(
    reply: Reply<CompleteAndClaimOutcome>,
) -> (Reply<BatchOutcomes>, Reply<PackedClaimedFlows>) {
    let state = Arc::new(Mutex::new(JoinedCompleteClaim {
        completed: None,
        claimed: None,
        reply: Some(reply),
    }));
    let for_complete = Arc::clone(&state);
    let complete_reply: Reply<BatchOutcomes> = Box::new(move |result| {
        let ready = {
            let mut guard = for_complete.lock().unwrap_or_else(PoisonError::into_inner);
            guard.completed = Some(result);
            match (guard.completed.as_ref(), guard.claimed.as_ref()) {
                (Some(_), Some(_)) => guard.reply.take().and_then(|reply| {
                    Some((reply, guard.completed.take()?, guard.claimed.take()?))
                }),
                _ => None,
            }
        };
        if let Some((reply, completed, claimed)) = ready {
            reply(Ok(CompleteAndClaimOutcome { completed, claimed }));
        }
    });
    let claim_reply: Reply<PackedClaimedFlows> = Box::new(move |result| {
        let ready = {
            let mut guard = state.lock().unwrap_or_else(PoisonError::into_inner);
            guard.claimed = Some(result);
            match (guard.completed.as_ref(), guard.claimed.as_ref()) {
                (Some(_), Some(_)) => guard.reply.take().and_then(|reply| {
                    Some((reply, guard.completed.take()?, guard.claimed.take()?))
                }),
                _ => None,
            }
        };
        if let Some((reply, completed, claimed)) = ready {
            reply(Ok(CompleteAndClaimOutcome { completed, claimed }));
        }
    });
    (complete_reply, claim_reply)
}

/// Outcome of a fast-path batch (`Create` or `Complete`), avoiding a per-item
/// `Vec<ItemOutcome>` allocation on the common all-success hot path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchOutcomes {
    /// Every item in the batch succeeded (`count` items).
    AllOk(usize),
    /// One or more items failed; outcomes are in request order.
    Items(Vec<ItemOutcome>),
}

impl BatchOutcomes {
    /// Converts a vector of item outcomes into the compact representation.
    #[must_use]
    pub fn from_vec(outcomes: Vec<ItemOutcome>) -> Self {
        if outcomes.iter().all(Result::is_ok) {
            Self::AllOk(outcomes.len())
        } else {
            Self::Items(outcomes)
        }
    }

    /// Materializes a `Vec<ItemOutcome>` in request order.
    #[must_use]
    pub fn into_vec(self) -> Vec<ItemOutcome> {
        match self {
            Self::AllOk(count) => vec![Ok(()); count],
            Self::Items(outcomes) => outcomes,
        }
    }
}

/// A byte slice `[start .. start + len]` inside a batch's backing slab.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ByteSpan {
    /// Byte offset from the start of the backing slab.
    pub start: u32,
    /// Length in bytes.
    pub len: u32,
}

impl ByteSpan {
    /// Creates a span from a `u32` byte offset and length.
    #[must_use]
    pub const fn new(start: u32, len: u32) -> Self {
        Self { start, len }
    }

    /// Whether the span is empty.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.len == 0
    }

    /// Borrows this span from `data`, returning an empty slice if out of bounds.
    #[must_use]
    pub fn slice(self, data: &[u8]) -> &[u8] {
        let (Ok(start), Ok(len)) = (usize::try_from(self.start), usize::try_from(self.len)) else {
            return &[];
        };
        let end = start.saturating_add(len);
        data.get(start..end).unwrap_or_default()
    }

    /// Shifts this span forward by `base` bytes, returning `None` on `u32`
    /// overflow.
    #[must_use]
    pub fn shifted(self, base: u32) -> Option<Self> {
        Some(Self {
            start: self.start.checked_add(base)?,
            len: self.len,
        })
    }
}

/// One Flow to create inside a [`PackedCreateFlows`] batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PackedCreateItem {
    /// Flow id span inside `PackedCreateFlows::data`.
    pub id: ByteSpan,
    /// Per-item partition span, if given (overrides batch-level partition).
    pub partition: Option<ByteSpan>,
    /// Payload span, if any.
    pub payload: Option<ByteSpan>,
}

/// Flows of one type and state backed by a single shared byte slab.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackedCreateFlows {
    /// Shared slab holding `flow_type`, `state`, optional batch `partition`,
    /// and every item's `id`, `partition`, and `payload`.
    pub data: Arc<[u8]>,
    /// Flow type span inside `data`.
    pub flow_type: ByteSpan,
    /// Initial state span inside `data`.
    pub state: ByteSpan,
    /// Batch-level partition span for items without their own.
    pub partition: Option<ByteSpan>,
    /// First eligible time; the committed time when absent.
    pub run_at_ms: Option<u64>,
    /// Claim priority, 0 through 2.
    pub priority: u8,
    /// The Flows, in request order.
    pub items: Vec<PackedCreateItem>,
}

impl PackedCreateFlows {
    /// Backing slab bytes.
    #[must_use]
    pub fn data(&self) -> &[u8] {
        &self.data
    }

    /// Flow type bytes.
    #[must_use]
    pub fn flow_type(&self) -> &[u8] {
        self.flow_type.slice(&self.data)
    }

    /// Initial state bytes.
    #[must_use]
    pub fn state(&self) -> &[u8] {
        self.state.slice(&self.data)
    }

    /// Batch-level default partition bytes, if set.
    #[must_use]
    pub fn partition(&self) -> Option<&[u8]> {
        self.partition.map(|span| span.slice(&self.data))
    }

    /// Flow id bytes for `item`.
    #[must_use]
    pub fn item_id(&self, item: &PackedCreateItem) -> &[u8] {
        item.id.slice(&self.data)
    }

    /// Effective partition bytes for `item` (item's own, else batch default).
    #[must_use]
    pub fn item_partition(&self, item: &PackedCreateItem) -> Option<&[u8]> {
        item.partition
            .or(self.partition)
            .map(|span| span.slice(&self.data))
    }

    /// Payload bytes for `item`, if any.
    #[must_use]
    pub fn item_payload(&self, item: &PackedCreateItem) -> Option<&[u8]> {
        item.payload.map(|span| span.slice(&self.data))
    }

    /// Materializes owned [`CreateFlows`] for services that do not yet
    /// implement [`super::QueueService::create_many_packed`].
    #[must_use]
    pub fn into_unpacked(self) -> CreateFlows {
        let flows = self
            .items
            .iter()
            .map(|item| NewFlow {
                id: self.item_id(item).to_vec(),
                partition: self.item_partition(item).map(<[u8]>::to_vec),
                payload: self.item_payload(item).map(<[u8]>::to_vec),
            })
            .collect();
        CreateFlows {
            flow_type: self.flow_type().to_vec(),
            state: self.state().to_vec(),
            run_at_ms: self.run_at_ms,
            priority: self.priority,
            flows,
        }
    }
}

/// One completion inside a [`PackedCompleteFlows`] batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PackedCompleteItem {
    /// Flow id span inside `PackedCompleteFlows::data`.
    pub id: ByteSpan,
    /// Per-item partition span, if given (overrides batch-level partition).
    pub partition: Option<ByteSpan>,
    /// Lease token span.
    pub lease_token: ByteSpan,
    /// Fencing token from the claim.
    pub fence: u64,
    /// Result span, if any.
    pub result: Option<ByteSpan>,
}

/// A batch of completions backed by a single shared byte slab.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackedCompleteFlows {
    /// Shared slab holding optional batch `partition` and every item's `id`,
    /// `partition`, `lease_token`, and `result`.
    pub data: Arc<[u8]>,
    /// Batch-level partition span for items without their own.
    pub partition: Option<ByteSpan>,
    /// Completions, in request order.
    pub items: Vec<PackedCompleteItem>,
}

impl PackedCompleteFlows {
    /// Backing slab bytes.
    #[must_use]
    pub fn data(&self) -> &[u8] {
        &self.data
    }

    /// Batch-level default partition bytes, if set.
    #[must_use]
    pub fn partition(&self) -> Option<&[u8]> {
        self.partition.map(|span| span.slice(&self.data))
    }

    /// Flow id bytes for `item`.
    #[must_use]
    pub fn item_id(&self, item: &PackedCompleteItem) -> &[u8] {
        item.id.slice(&self.data)
    }

    /// Effective partition bytes for `item` (item's own, else batch default).
    #[must_use]
    pub fn item_partition(&self, item: &PackedCompleteItem) -> Option<&[u8]> {
        item.partition
            .or(self.partition)
            .map(|span| span.slice(&self.data))
    }

    /// Lease token bytes for `item`.
    #[must_use]
    pub fn item_lease_token(&self, item: &PackedCompleteItem) -> &[u8] {
        item.lease_token.slice(&self.data)
    }

    /// Result bytes for `item`, if any.
    #[must_use]
    pub fn item_result(&self, item: &PackedCompleteItem) -> Option<&[u8]> {
        item.result.map(|span| span.slice(&self.data))
    }

    /// Materializes owned [`CompleteFlow`]s for services that do not yet
    /// implement [`super::QueueService::complete_many_packed`].
    #[must_use]
    pub fn into_unpacked(self) -> Vec<CompleteFlow> {
        self.items
            .iter()
            .map(|item| CompleteFlow {
                id: self.item_id(item).to_vec(),
                partition: self.item_partition(item).map(<[u8]>::to_vec),
                lease_token: self.item_lease_token(item).to_vec(),
                fence: item.fence,
                result: self.item_result(item).map(<[u8]>::to_vec),
            })
            .collect()
    }
}
