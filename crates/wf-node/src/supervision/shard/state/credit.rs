//! Limit credits of governed claims on a shard (ADR-014 step 15): a claim
//! draws one credit per Flow it takes from the pool its composition spent,
//! stamping it on the Flow; a credited Flow that leaves `running` queues
//! its credit for release, delivered once the round is durable. Replay
//! queues the releases of the log again; a release of a credit already
//! released changes nothing.

use std::collections::VecDeque;
use std::sync::{Mutex, PoisonError};

use wf_application::commands::flow::FlowCommand;
use wf_application::commands::flow::effect::Credit;
use wf_application::commands::flow::mutate::Change;
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::Partition;
use wf_domain::workflow::WorkflowRecord;

use super::records::SlotId;
use super::{Key, ShardState};

const RUNNING: &[u8] = b"running";

/// The credits a governed claim spent, for its shards to stamp.
pub(crate) struct CreditPool {
    scope: Vec<u8>,
    shard_id: u64,
    ids: Mutex<VecDeque<Vec<u8>>>,
}

impl CreditPool {
    pub(crate) fn new(scope: Vec<u8>, shard_id: u64, ids: Vec<Vec<u8>>) -> Self {
        Self {
            scope,
            shard_id,
            ids: Mutex::new(ids.into()),
        }
    }

    /// Drains up to `count` reservation ids under a single lock acquisition so
    /// a shard batch does not lock the pool once per Flow.
    pub(crate) fn take_up_to(&self, count: usize) -> Vec<Vec<u8>> {
        if count == 0 {
            return Vec::new();
        }
        let mut guard = self.ids.lock().unwrap_or_else(PoisonError::into_inner);
        let take = count.min(guard.len());
        let mut taken = Vec::with_capacity(take);
        for _ in 0..take {
            if let Some(id) = guard.pop_front() {
                taken.push(id);
            }
        }
        taken
    }

    /// Returns any unused reservation ids back to the pool in a single lock.
    pub(crate) fn return_unused(&self, unused: Vec<Vec<u8>>) {
        if unused.is_empty() {
            return;
        }
        let mut guard = self.ids.lock().unwrap_or_else(PoisonError::into_inner);
        for id in unused.into_iter().rev() {
            guard.push_front(id);
        }
    }

    /// Wraps a previously taken reservation id into a [`Credit`].
    pub(crate) fn credit(&self, reservation_id: Vec<u8>) -> Credit {
        Credit {
            scope: self.scope.clone(),
            shard_id: self.shard_id,
            reservation_id,
        }
    }

    /// The credits no Flow took.
    pub(crate) fn left(&self) -> Vec<Vec<u8>> {
        self.ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain(..)
            .collect()
    }
}

/// A credit lease to renew: the credit, the extended lease's length and
/// the command time.
pub(crate) type Renewal = (Credit, u64, u64);

impl ShardState {
    /// The credit lease to renew before extending the lease of the Flow
    /// `command` names, as Elixir's `maybe_renew_governance_limit/2`: only
    /// for a governed Flow whose current lease the command holds, and only
    /// once (audit G54).
    pub(crate) fn unrenewed_extension(
        &self,
        wall: u64,
        command: &FlowCommand,
        partition: &Partition,
    ) -> Option<Renewal> {
        let FlowCommand::Mutate(mutation) = command else {
            return None;
        };
        let Change::ExtendLease {
            lease_ms,
            renewed: false,
            ..
        } = mutation.change
        else {
            return None;
        };
        let entry = self.hot(&(partition.clone(), mutation.id.clone()))?;
        let held =
            entry.record.lease().is_some_and(|lease| {
                mutation.lease_token.as_deref() == Some(lease.token.as_bytes())
            }) && entry.record.fence().get() == mutation.fence;
        let credit = entry
            .meta
            .as_deref()
            .and_then(|meta| meta.governance.as_deref())
            .and_then(|governance| governance.credit.clone())?;
        held.then(|| (credit, lease_ms, mutation.now_ms.unwrap_or(wall)))
    }

    /// Queues the credit of a Flow leaving `running`.
    pub(super) fn note_credit(
        &mut self,
        was_running: bool,
        record: &WorkflowRecord,
        meta: Option<&FlowMeta>,
    ) {
        if !was_running || record.state() == RUNNING {
            return;
        }
        if let Some(credit) = meta
            .and_then(|meta| meta.governance.as_deref())
            .and_then(|governance| governance.credit.clone())
        {
            self.credit_releases.push(credit);
        }
    }

    /// Whether a release waits for delivery.
    pub(crate) fn has_credit_releases(&self) -> bool {
        !self.credit_releases.is_empty()
    }

    /// The releases to deliver once this round is durable.
    pub(crate) fn take_credit_releases(&mut self) -> Vec<Credit> {
        std::mem::take(&mut self.credit_releases)
    }

    /// Stamps a claimed Flow with its credit in place inside the hot slab with
    /// zero `WorkflowRecord` clone and zero remove/re-insert churn.
    pub(super) fn stamp_credit_slot(&mut self, slot: SlotId, credit: Credit) -> bool {
        let defaults = self.defaults();
        let Some(entry) = self.records.slot_mut(slot) else {
            return false;
        };
        let meta = entry.meta.get_or_insert_with(|| Box::new(defaults));
        let governance = meta.governance.get_or_insert_with(Box::default);
        governance.credit = Some(credit);
        true
    }

    /// Stamps a claimed Flow with its credit in place by `(partition, id)`
    /// during `CLAIM_CREDITED` / `RECLAIM_CREDITED` replay.
    pub(super) fn stamp_credit_in_place(
        &mut self,
        partition: &Partition,
        id: &[u8],
        credit: Credit,
    ) -> bool {
        let defaults = self.defaults();
        let Some((_, _, entry)) = self.records.hot_slot_kv_mut_ref(partition, id) else {
            return false;
        };
        let meta = entry.meta.get_or_insert_with(|| Box::new(defaults));
        let governance = meta.governance.get_or_insert_with(Box::default);
        governance.credit = Some(credit);
        true
    }

    /// Whether `flow_type`'s installed policy configures `indexed_attributes`
    /// (requiring the full `stamp_credit` + `Logged::Put` path to refresh
    /// `meta.indexed_attributes`).
    pub(super) fn has_indexed_attr_policy(&self, flow_type: &[u8]) -> bool {
        self.policy(flow_type).is_some_and(|installed| {
            installed
                .policy
                .indexed_attributes
                .as_ref()
                .is_some_and(|names| !names.is_empty())
        })
    }

    /// Stamps a claimed Flow with its credit; the claim is then logged as
    /// the Flow's after-image.
    pub(super) fn stamp_credit(&mut self, key: &Key, credit: Credit) -> bool {
        let defaults = self.defaults();
        let Some(entry) = self.hot(key) else {
            return false;
        };
        let mut meta = entry.meta.as_deref().cloned().unwrap_or(defaults);
        let mut governance = meta.governance.take().map(|held| *held).unwrap_or_default();
        governance.credit = Some(credit);
        meta.governance = Some(Box::new(governance));
        let flow = (entry.record.clone(), entry.priority, Some(Box::new(meta)));
        self.put(key.clone(), flow, None);
        true
    }
}
