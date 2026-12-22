//! What a type's policy asks of the shard's direct paths, worked out once.

use super::{FlowPolicy, Mode};

/// Precomputed capability bitmask on an installed policy so shard hot paths
/// check O(1) flags instead of re-scanning states or falling back on unrelated
/// policies.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PolicyFlags(u8);

impl PolicyFlags {
    const FIFO: u8 = 1 << 0;
    const INDEXED_ATTRS: u8 = 1 << 1;
    const RETRY_OVERRIDE: u8 = 1 << 2;
    const LIFECYCLE_OVERRIDE: u8 = 1 << 3;
    const STATE_GOVERNANCE: u8 = 1 << 4;

    #[must_use]
    pub(super) fn from_policy(policy: &FlowPolicy) -> Self {
        let mut bits = 0_u8;
        if policy
            .states
            .values()
            .any(|state| state.mode == Some(Mode::Fifo))
        {
            bits |= Self::FIFO;
        }
        if policy
            .indexed_attributes
            .as_ref()
            .is_some_and(|names| !names.is_empty())
            || policy.indexed_state_meta.is_some()
        {
            bits |= Self::INDEXED_ATTRS;
        }
        if policy.retry.is_some() || policy.states.values().any(|state| state.retry.is_some()) {
            bits |= Self::RETRY_OVERRIDE;
        }
        if policy.max_active_ms.is_some()
            || policy.retention.is_some()
            || policy
                .states
                .values()
                .any(|state| state.retention.is_some())
        {
            bits |= Self::LIFECYCLE_OVERRIDE;
        }
        if policy
            .states
            .values()
            .any(|state| state.governance.is_some())
        {
            bits |= Self::STATE_GOVERNANCE;
        }
        Self(bits)
    }

    /// Whether any state configures `Mode::Fifo`.
    #[must_use]
    pub const fn has_fifo(self) -> bool {
        self.0 & Self::FIFO != 0
    }

    /// Whether the policy indexes attributes or `state_meta`.
    #[must_use]
    pub const fn has_indexed_attrs(self) -> bool {
        self.0 & Self::INDEXED_ATTRS != 0
    }

    /// Whether this policy forces terminal direct paths (`FAIL`/`CANCEL`) to fall back.
    #[must_use]
    pub const fn blocks_direct_terminal(self) -> bool {
        self.0 & (Self::FIFO | Self::INDEXED_ATTRS | Self::LIFECYCLE_OVERRIDE) != 0
    }

    /// Whether this policy forces state-changing direct paths to fall back.
    #[must_use]
    pub const fn blocks_direct_transition(self) -> bool {
        self.0
            & (Self::FIFO | Self::INDEXED_ATTRS | Self::LIFECYCLE_OVERRIDE | Self::STATE_GOVERNANCE)
            != 0
    }

    /// Whether this policy forces `RETRY` direct path to fall back.
    #[must_use]
    pub const fn blocks_direct_retry(self) -> bool {
        (self.0 & Self::RETRY_OVERRIDE != 0) || self.blocks_direct_transition()
    }
}
