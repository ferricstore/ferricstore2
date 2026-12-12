//! Waiter request, arrival, and partition-matching types (ADR-013).

use std::sync::Arc;
use std::time::Instant;

use wf_application::commands::queue::{Cancellation, ClaimFlows, Partition};

/// What a parked claim does next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wake {
    /// Try again: a matching Flow may be claimable.
    Retry,
    /// The deadline passed.
    Expired,
    /// The requester is gone.
    Cancelled,
    /// The node is stopping.
    Stopped,
    /// Too many claims are parked.
    Full,
}

/// Partition scope of a parked claim, mirroring `ClaimFlows::allows`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PartitionScope {
    /// Accepts every partition (`partitions.is_none() && any_partition`).
    Any,
    /// Accepts every auto bucket (`partitions.is_none() && !any_partition`).
    Auto,
    /// Accepts only the explicitly listed partitions.
    Listed(Arc<[Partition]>),
}

/// Partition classification of an [`Arrival`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ArrivalPartition {
    /// One or more auto-bucket Flows (`Partition::Auto(_)`).
    Auto,
    /// One or more Flows in one named partition (`Partition::Named(_)`).
    Named(Vec<u8>),
}

impl ArrivalPartition {
    /// Classifies a parsed [`Partition`].
    pub(crate) fn from_partition(partition: &Partition) -> Self {
        match partition {
            Partition::Auto(_) => Self::Auto,
            Partition::Named(name) => Self::Named(name.clone()),
        }
    }

    /// Classifies raw partition bytes as stored in WAL records.
    pub(crate) fn from_bytes(name: &[u8]) -> Self {
        match Partition::parse(name) {
            Partition::Auto(_) => Self::Auto,
            Partition::Named(owned) => Self::Named(owned),
        }
    }
}

/// How a parked claim's partition scope matches an [`ArrivalPartition`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PartitionMatch {
    /// Cannot match: do not wake.
    None,
    /// Definitely matches: wake and consume one unit of arrival budget.
    Guaranteed,
    /// May match: wake without consuming arrival budget.
    Conservative,
}

/// Decision for one parked waiter visited while processing an [`Arrival`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WaiterAction {
    Skip,
    Cancel,
    Expire,
    WakeGuaranteed,
    WakeConservative,
}

/// A blocking claim that found nothing.
pub(crate) struct Parked {
    pub(crate) flow_type: Vec<u8>,
    /// Allowed states; any state when empty.
    pub(crate) states: Vec<Vec<u8>>,
    /// Required priority; any priority when absent.
    pub(crate) priority: Option<u8>,
    /// Partition filter of this claim.
    pub(crate) scope: PartitionScope,
    /// Whether the request uses an explicit client `now_ms` clock.
    pub(crate) custom_clock: bool,
    /// Whether the request claims only expired leases (`state == ["running"]`).
    pub(crate) running_only: bool,
    /// The bucket epoch read before the attempt that found nothing.
    pub(crate) epoch: u64,
    /// When to give up; never when absent.
    pub(crate) deadline: Option<Instant>,
    /// The earliest time a matching Flow falls due, if known.
    pub(crate) due: Option<Instant>,
    /// Non-zero tag for O(1) eviction via [`Message::Remove`]; `0` if untagged.
    pub(crate) tag: u64,
    pub(crate) cancellation: Option<Cancellation>,
    pub(crate) resume: Box<dyn FnOnce(Wake) + Send>,
}

impl Parked {
    /// Builds a [`Parked`] entry from an in-flight claim request.
    pub(crate) fn for_claim(
        request: &ClaimFlows,
        partitions: Option<Arc<[Partition]>>,
        epoch: u64,
        (deadline, due): (Option<Instant>, Option<Instant>),
        resume: Box<dyn FnOnce(Wake) + Send>,
    ) -> Self {
        let scope = match partitions {
            Some(listed) => PartitionScope::Listed(listed),
            None if request.any_partition => PartitionScope::Any,
            None => PartitionScope::Auto,
        };
        Self {
            flow_type: request.flow_type.clone(),
            states: request.states.clone(),
            priority: request.priority,
            scope,
            custom_clock: request.now_ms.is_some(),
            running_only: request.running_only(),
            epoch,
            deadline,
            due,
            tag: 0,
            cancellation: request.cancellation.clone(),
            resume,
        }
    }

    pub(super) fn timer(&self) -> Option<Instant> {
        match (self.deadline, self.due) {
            (Some(deadline), Some(due)) => Some(deadline.min(due)),
            (deadline, due) => deadline.or(due),
        }
    }

    pub(super) fn is_cancelled(&self) -> bool {
        self.cancellation
            .as_ref()
            .is_some_and(Cancellation::is_cancelled)
    }

    pub(super) fn matches_queue(&self, arrival: &Arrival) -> bool {
        self.flow_type == arrival.flow_type
            && (self.states.is_empty() || self.states.contains(&arrival.state))
            && self
                .priority
                .is_none_or(|priority| priority == arrival.priority)
    }

    pub(super) fn partition_match(&self, partition: &ArrivalPartition) -> PartitionMatch {
        match (&self.scope, partition) {
            (PartitionScope::Any, _) | (PartitionScope::Auto, ArrivalPartition::Auto) => {
                PartitionMatch::Guaranteed
            }
            (PartitionScope::Auto, ArrivalPartition::Named(_)) => PartitionMatch::None,
            (PartitionScope::Listed(listed), ArrivalPartition::Auto) => {
                if listed
                    .iter()
                    .any(|entry| matches!(entry, Partition::Auto(_)))
                {
                    PartitionMatch::Conservative
                } else {
                    PartitionMatch::None
                }
            }
            (PartitionScope::Listed(listed), ArrivalPartition::Named(name)) => {
                if listed
                    .iter()
                    .any(|entry| matches!(entry, Partition::Named(other) if other == name))
                {
                    PartitionMatch::Guaranteed
                } else {
                    PartitionMatch::None
                }
            }
        }
    }

    pub(super) fn compatible_due(&self, other: &Self) -> bool {
        let states_overlap = self.states.is_empty()
            || other.states.is_empty()
            || self.states.iter().any(|state| other.states.contains(state));
        let priority_compatible = match (self.priority, other.priority) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        };
        states_overlap && priority_compatible
    }

    pub(super) fn classify(
        &self,
        arrival: &Arrival,
        now: Instant,
        remaining: usize,
    ) -> WaiterAction {
        if self.is_cancelled() {
            return WaiterAction::Cancel;
        }
        if self.deadline.is_some_and(|deadline| deadline <= now) {
            return WaiterAction::Expire;
        }
        if !self.matches_queue(arrival) {
            return WaiterAction::Skip;
        }
        let exact =
            !self.custom_clock && !self.running_only && arrival.state.as_slice() != b"running";
        match self.partition_match(&arrival.partition) {
            PartitionMatch::None => WaiterAction::Skip,
            PartitionMatch::Guaranteed if exact => {
                if remaining > 0 {
                    WaiterAction::WakeGuaranteed
                } else {
                    WaiterAction::Skip
                }
            }
            PartitionMatch::Guaranteed | PartitionMatch::Conservative => {
                if remaining > 0 || self.custom_clock {
                    WaiterAction::WakeConservative
                } else {
                    WaiterAction::Skip
                }
            }
        }
    }
}

/// Created or freed Flows of one queue and partition scope in one shard round.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Arrival {
    pub(crate) flow_type: Vec<u8>,
    pub(crate) state: Vec<u8>,
    pub(crate) priority: u8,
    pub(crate) partition: ArrivalPartition,
    /// Number of Flows represented by this arrival (at least 1).
    pub(crate) count: usize,
}

impl Arrival {
    /// Merges an [`Arrival`] into `out`, coalescing identical
    /// `(flow_type, state, priority, partition)` keys by summing `count`.
    pub(crate) fn merge(out: &mut Vec<Self>, arrival: Self) {
        let add = arrival.count.max(1);
        if let Some(existing) = out.iter_mut().find(|item| {
            item.flow_type == arrival.flow_type
                && item.state == arrival.state
                && item.priority == arrival.priority
                && item.partition == arrival.partition
        }) {
            existing.count = existing.count.saturating_add(add);
        } else {
            out.push(Self {
                count: add,
                ..arrival
            });
        }
    }

    /// Merges one borrowed arrival into `out`, allocating only on the first
    /// occurrence of each `(flow_type, state, priority, partition)` key.
    pub(crate) fn merge_borrowed(
        out: &mut Vec<Self>,
        flow_type: &[u8],
        state: &[u8],
        priority: u8,
        partition: &Partition,
    ) {
        let matches_part = |existing: &ArrivalPartition| match (existing, partition) {
            (ArrivalPartition::Auto, Partition::Auto(_)) => true,
            (ArrivalPartition::Named(a), Partition::Named(b)) => a == b,
            _ => false,
        };
        if let Some(existing) = out.iter_mut().find(|item| {
            item.flow_type.as_slice() == flow_type
                && item.state.as_slice() == state
                && item.priority == priority
                && matches_part(&item.partition)
        }) {
            existing.count = existing.count.saturating_add(1);
        } else {
            out.push(Self {
                flow_type: flow_type.to_vec(),
                state: state.to_vec(),
                priority,
                partition: ArrivalPartition::from_partition(partition),
                count: 1,
            });
        }
    }
}

/// Work for the waiter thread.
pub(crate) enum Message {
    Park(Parked),
    Arrived(Vec<Arrival>),
    /// Evicts a removable parked waiter by its non-zero tag without resuming it.
    Remove(u64),
    Stop,
}
