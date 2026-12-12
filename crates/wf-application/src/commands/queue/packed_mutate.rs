//! Packed zero-per-item-allocation batch types for compact workflow lifecycle
//! mutations (`FLOW.TRANSITION_MANY`, `FLOW.RETRY_MANY`, `FLOW.FAIL_MANY`,
//! `FLOW.CANCEL_MANY`).

use std::sync::Arc;

use super::ByteSpan;

/// Which compact lifecycle mutation a [`PackedMutationBatch`] applies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PackedMutationKind {
    /// `FLOW.TRANSITION_MANY` (`0x9B` / `0x9C`).
    Transition,
    /// `FLOW.RETRY_MANY` (`0x97` / `0x98`).
    Retry,
    /// `FLOW.FAIL_MANY` (`0x92` / `0x93`).
    Fail,
    /// `FLOW.CANCEL_MANY` (`0x99` / `0x9A`).
    Cancel,
}

/// One item inside a [`PackedMutationBatch`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PackedMutationItem {
    /// Flow id span inside [`PackedMutationBatch::data`].
    pub id: ByteSpan,
    /// Per-item partition span, if given (overrides batch-level partition).
    pub partition: Option<ByteSpan>,
    /// Lease token span, if present (`Some` for fail/retry, optional for
    /// transition, `None` for cancel).
    pub lease_token: Option<ByteSpan>,
    /// Fencing token.
    pub fence: u64,
}

/// An independent compact mutation batch backed by a single shared byte slab.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackedMutationBatch {
    /// Operation kind.
    pub kind: PackedMutationKind,
    /// Shared slab holding states, optional batch partition, and every item's
    /// `id`, `partition`, and `lease_token`.
    pub data: Arc<[u8]>,
    /// `from_state` span for [`PackedMutationKind::Transition`].
    pub from_state: Option<ByteSpan>,
    /// `to_state` span for [`PackedMutationKind::Transition`].
    pub to_state: Option<ByteSpan>,
    /// Batch-level partition span for items without their own.
    pub partition: Option<ByteSpan>,
    /// Optional scheduled run time (`Transition` and `Retry`).
    pub run_at_ms: Option<u64>,
    /// Optional client clock (only populated when server trusts client clocks).
    pub now_ms: Option<u64>,
    /// Items in request order.
    pub items: Vec<PackedMutationItem>,
}

impl PackedMutationBatch {
    /// Backing slab bytes.
    #[must_use]
    pub fn data(&self) -> &[u8] {
        &self.data
    }

    /// Flow id bytes for `item`.
    #[must_use]
    pub fn item_id(&self, item: &PackedMutationItem) -> &[u8] {
        item.id.slice(&self.data)
    }

    /// Effective partition bytes for `item` (item's own, else batch default).
    #[must_use]
    pub fn item_partition(&self, item: &PackedMutationItem) -> Option<&[u8]> {
        item.partition
            .or(self.partition)
            .map(|span| span.slice(&self.data))
    }

    /// Lease token bytes for `item`, if any.
    #[must_use]
    pub fn item_lease_token(&self, item: &PackedMutationItem) -> Option<&[u8]> {
        item.lease_token.map(|span| span.slice(&self.data))
    }
}
