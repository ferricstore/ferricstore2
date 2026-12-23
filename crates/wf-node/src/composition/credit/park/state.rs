//! Blocking deadline state and helpers for governed claim parking.

use std::sync::Arc;
use std::time::{Duration, Instant};

use wf_application::commands::queue::{Cancellation, ClaimFlows, Partition, ServiceError};

use crate::supervision::waiters::Arrival;
#[cfg(test)]
use crate::supervision::waiters::Waiters;

use super::super::super::router::Router;
use super::super::Cache;

/// Two bucket-disjoint sentinel `flow_type` keys retained for unit-test
/// compatibility around `Waiters::bucket_for` isolation.
#[cfg(test)]
pub(in super::super) const CREDIT_WAIT_KEY_A: &[u8] = b"\0wf:credit-wait:0";
#[cfg(test)]
pub(in super::super) const CREDIT_WAIT_KEY_B: &[u8] = b"\0wf:credit-wait:1";

/// Blocking mode of a governed claim, preserving the original deadline across
/// wakeup retries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super) enum Blocking {
    No,
    Until(Instant),
    Forever,
}

impl Blocking {
    pub(in super::super) fn from_block_ms(block_ms: Option<u64>) -> Self {
        match block_ms {
            None => Self::No,
            Some(0) => Self::Forever,
            Some(ms) => Instant::now()
                .checked_add(Duration::from_millis(ms))
                .map_or(Self::Forever, Self::Until),
        }
    }

    pub(in super::super) fn deadline(self) -> Option<Instant> {
        match self {
            Self::Until(deadline) => Some(deadline),
            Self::No | Self::Forever => None,
        }
    }

    pub(in super::super) fn is_expired(self, now: Instant) -> bool {
        matches!(self, Self::Until(deadline) if deadline <= now)
    }
}

/// Context carried across `claim_with_credits` so a blocking claim that finds
/// zero Flows parks on [`Router::waiters`] after releasing all unused credits.
pub(in super::super) struct EmptyPark {
    pub(in super::super) cache: Cache,
    pub(in super::super) blocking: Blocking,
    pub(in super::super) arrival_epoch: u64,
    /// The arrival that woke the claim.
    pub(in super::super) woken: Option<Arc<Arrival>>,
}

pub(super) fn remaining_block_ms(blocking: Blocking) -> Option<u64> {
    match blocking {
        Blocking::No => None,
        Blocking::Forever => Some(0),
        Blocking::Until(deadline) => {
            let left = deadline.saturating_duration_since(Instant::now());
            let ms = u64::try_from(left.as_millis()).unwrap_or(u64::MAX);
            Some(ms.max(1))
        }
    }
}

pub(super) fn parse_partitions(request: &ClaimFlows) -> Option<Vec<Partition>> {
    request
        .partitions
        .as_ref()
        .map(|names| names.iter().map(|name| Partition::parse(name)).collect())
}

pub(in super::super) fn has_holder_shards(router: &Router, request: &ClaimFlows) -> bool {
    let partitions = parse_partitions(request);
    !router.holders(request, partitions.as_deref()).is_empty()
}

pub(in super::super) fn is_cancelled(request: &ClaimFlows) -> bool {
    request
        .cancellation
        .as_ref()
        .is_some_and(Cancellation::is_cancelled)
}

pub(in super::super) fn is_credit_exhausted(error: &ServiceError) -> bool {
    matches!(
        error,
        ServiceError::Governance(denial) if denial.code() == b"GOVERNANCE_LIMIT_EXCEEDED"
    )
}

#[cfg(test)]
pub(in super::super) fn credit_wait_key(flow_type: &[u8]) -> &'static [u8] {
    if Waiters::bucket_for(flow_type) == Waiters::bucket_for(CREDIT_WAIT_KEY_A) {
        CREDIT_WAIT_KEY_B
    } else {
        CREDIT_WAIT_KEY_A
    }
}
