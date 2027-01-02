//! Waiter request, arrival, and partition-matching types (ADR-013).

use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::Instant;

use wf_application::commands::queue::{Cancellation, ClaimFlows, Partition, Preference};

use super::woken::Woken;

/// What a parked claim does next.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Wake {
    Retry,
    /// Retry for a Flow of an arrival; a claim that leaves it passes the wake
    /// on ([`Woken::left_by`]).
    Arrived(Woken),
    Expired,
    Cancelled,
    Stopped,
    Full,
}

/// Partition scope of a parked claim, mirroring `ClaimFlows::allows`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PartitionScope {
    Any,
    Auto,
    Listed(Arc<[Partition]>),
    /// Timer-only waiter (e.g., credit-waiter backup probe): tracked only in
    /// the slab, `by_tag`, `timers`, and cancellation counters — never linked
    /// into `by_type` arrival queues, never touches epoch buckets, and never
    /// participates in Flow `due`-timer propagation.
    TimerOnly,
}

/// Partition classification of an [`Arrival`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ArrivalPartition {
    Auto,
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

    /// Whether a Flow of the partition called `name` is one of these.
    pub(super) fn matches(&self, name: &[u8]) -> bool {
        match self {
            Self::Auto => Partition::auto_bucket(name).is_some(),
            Self::Named(own) => own.as_slice() == name,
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
    /// The partitions and states whose arrivals wake it before others
    /// (ADR-050, ADR-066).
    pub(crate) prefer: Option<Box<Preference>>,
    /// Whether the request uses an explicit client `now_ms` clock.
    pub(crate) custom_clock: bool,
    /// Whether the request claims only expired leases (`state == ["running"]`).
    pub(crate) running_only: bool,
    /// Whether it takes over Flows whose leases ended.
    pub(crate) reclaims: bool,
    /// The bucket epoch read before the attempt that found nothing.
    pub(crate) epoch: u64,
    /// When to give up; never when absent.
    pub(crate) deadline: Option<Instant>,
    /// The earliest time a matching Flow falls due, if known.
    pub(crate) due: Option<Instant>,
    /// The arrival it was woken for, if any. While it waits, kept only as what
    /// told of `due`: it saw all there was else.
    pub(crate) woken: Option<Woken>,
    /// Which Flows it may take, as a number other than 0: claims with the same
    /// one may take the same.
    pub(crate) takes: u64,
    /// Non-zero tag for O(1) eviction via [`Message::Remove`]; `0` if untagged.
    pub(crate) tag: u64,
    pub(crate) cancellation: Option<Cancellation>,
    pub(crate) resume: Box<dyn FnOnce(Wake) + Send>,
}

/// A number for the Flows of its type `request` may take from `scope`.
fn takes(request: &ClaimFlows, scope: &PartitionScope) -> u64 {
    let mut hash = std::hash::DefaultHasher::new();
    request.states.hash(&mut hash);
    request.priority.hash(&mut hash);
    request.reclaim.is_some().hash(&mut hash);
    request.now_ms.is_some().hash(&mut hash);
    request.governance.scope.hash(&mut hash);
    request.governance.shard.hash(&mut hash);
    std::mem::discriminant(scope).hash(&mut hash);
    if let PartitionScope::Listed(listed) = scope {
        listed.iter().for_each(|entry| entry.name().hash(&mut hash));
    }
    hash.finish().max(1)
}

impl Parked {
    /// Builds a [`Parked`] entry from an in-flight claim request.
    pub(crate) fn for_claim(
        request: &ClaimFlows,
        partitions: Option<Arc<[Partition]>>,
        epoch: u64,
        (deadline, due, woken): (Option<Instant>, Option<Instant>, Option<Woken>),
        resume: Box<dyn FnOnce(Wake) + Send>,
    ) -> Self {
        let scope = match partitions {
            Some(listed) => PartitionScope::Listed(listed),
            None if request.any_partition => PartitionScope::Any,
            None => PartitionScope::Auto,
        };
        let takes = takes(request, &scope);
        Self {
            flow_type: request.flow_type.clone(),
            states: request.states.clone(),
            priority: request.priority,
            scope,
            prefer: request.prefer.clone(),
            custom_clock: request.now_ms.is_some(),
            running_only: request.running_only(),
            reclaims: request.reclaim.is_some() || request.running_only(),
            epoch,
            deadline,
            due,
            woken,
            takes,
            tag: 0,
            cancellation: request.cancellation.clone(),
            resume,
        }
    }

    /// Builds a timer-only [`Parked`] entry without cloning a [`ClaimFlows`]
    /// request or touching any arrival epoch bucket (used for credit-waiter
    /// backup timers).
    pub(crate) fn for_timer(
        due: Option<Instant>,
        cancellation: Option<Cancellation>,
        resume: Box<dyn FnOnce(Wake) + Send>,
    ) -> Self {
        Self {
            flow_type: Vec::new(),
            states: Vec::new(),
            priority: None,
            scope: PartitionScope::TimerOnly,
            prefer: None,
            custom_clock: false,
            running_only: false,
            reclaims: false,
            epoch: 0,
            deadline: None,
            due,
            woken: None,
            takes: 0,
            tag: 0,
            cancellation,
            resume,
        }
    }

    /// Looks again, now that what it knows of is due or that more came. It still
    /// has to leave the Flow it was woken for to others if it takes another.
    pub(super) fn look_again(&mut self) -> Wake {
        self.woken.take().map_or(Wake::Retry, Wake::Arrived)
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
        let states = if arrival.lost {
            self.reclaims
        } else {
            self.states.is_empty() || self.states.contains(&arrival.state)
        };
        self.flow_type == arrival.flow_type
            && states
            && self
                .priority
                .is_none_or(|priority| priority == arrival.priority)
    }

    pub(super) fn partition_match(&self, partition: &ArrivalPartition) -> PartitionMatch {
        match (&self.scope, partition) {
            (PartitionScope::Any, _) | (PartitionScope::Auto, ArrivalPartition::Auto) => {
                PartitionMatch::Guaranteed
            }
            (PartitionScope::Auto, ArrivalPartition::Named(_)) | (PartitionScope::TimerOnly, _) => {
                PartitionMatch::None
            }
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

    /// Whether it may take a Flow of `arrival`, or only might: nobody tells it
    /// which automatic partition the Flow is in, or what a client's own clock
    /// says.
    pub(super) fn may_take(&self, arrival: &Arrival) -> PartitionMatch {
        if !self.matches_queue(arrival) {
            return PartitionMatch::None;
        }
        let exact = !self.custom_clock
            && (arrival.lost || (!self.running_only && arrival.state.as_slice() != b"running"));
        match self.partition_match(&arrival.partition) {
            PartitionMatch::Guaranteed if !exact => PartitionMatch::Conservative,
            matched => matched,
        }
    }

    /// Whether it looks again by `at` if nothing wakes it.
    pub(super) fn looks_by(&self, at: Instant) -> bool {
        self.due.is_some_and(|due| due <= at)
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
        match self.may_take(arrival) {
            PartitionMatch::Guaranteed if remaining > 0 => WaiterAction::WakeGuaranteed,
            PartitionMatch::Conservative if remaining > 0 || self.custom_clock => {
                WaiterAction::WakeConservative
            }
            _ => WaiterAction::Skip,
        }
    }
}

/// Created, freed or lost Flows of one queue and partition scope in one shard
/// round.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Arrival {
    pub(crate) flow_type: Vec<u8>,
    pub(crate) state: Vec<u8>,
    pub(crate) priority: u8,
    pub(crate) partition: ArrivalPartition,
    /// Number of Flows represented by this arrival (at least 1).
    pub(crate) count: usize,
    /// Whether they run and their leases ended: only a claim that reclaims may
    /// take them.
    pub(crate) lost: bool,
}

impl Arrival {
    /// One Flow of it.
    pub(super) fn one(&self) -> Self {
        Self {
            count: 1,
            ..self.clone()
        }
    }

    /// Merges an [`Arrival`] into `out`, coalescing identical
    /// `(flow_type, state, priority, partition, lost)` keys by summing `count`.
    pub(crate) fn merge(out: &mut Vec<Self>, arrival: Self) {
        let add = arrival.count.max(1);
        if let Some(existing) = out.iter_mut().find(|item| {
            item.flow_type == arrival.flow_type
                && item.state == arrival.state
                && item.priority == arrival.priority
                && item.partition == arrival.partition
                && item.lost == arrival.lost
        }) {
            existing.count = existing.count.saturating_add(add);
        } else {
            out.push(Self {
                count: add,
                ..arrival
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
    /// Evicts a batch of removable parked waiters by their non-zero tags.
    RemoveMany(Vec<u64>),
    /// Arms or updates the `due` timer on an already-parked tagged waiter.
    ArmTimer(u64, Instant),
    Stop,
}
