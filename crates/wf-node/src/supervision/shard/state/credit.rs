//! Limit credits of governed claims on a shard (ADR-014 step 15): a claim
//! draws one credit per Flow it takes from the pool its composition spent,
//! stamping it on the Flow; a credited Flow that leaves `running` queues
//! its credit for release, delivered once the round is durable, and so does
//! one taken back from a lost worker, whose new claim drew another. Replay
//! queues the releases of the log again; a release of a credit already
//! released changes nothing.

use std::collections::{HashSet, VecDeque};
use std::sync::{Mutex, PoisonError};

use wf_application::commands::flow::FlowCommand;
use wf_application::commands::flow::effect::Credit;
use wf_application::commands::flow::governance::Kind;
use wf_application::commands::flow::governance::limit::Owner;
use wf_application::commands::flow::governance::policy::{RUNNING_SCOPES, running_scope};
use wf_application::commands::flow::mutate::Change;
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::Partition;
use wf_domain::workflow::WorkflowRecord;

use super::cold::names::STATE_RUNNING;
use super::records::SlotId;
use super::{Entry, Key, ShardState};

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

/// The credit stamped on a Flow of `meta`.
pub(super) fn credit_of(meta: Option<&FlowMeta>) -> Option<&Credit> {
    meta?.governance.as_deref()?.credit.as_ref()
}

/// A credit lease to renew before a Flow's own lease is extended.
pub(crate) struct Renewal {
    /// The credit the Flow runs on.
    pub(crate) credit: Credit,
    /// The extended lease's length.
    pub(crate) lease_ms: u64,
    /// The command time.
    pub(crate) now_ms: u64,
    /// Whether its place was given back, or may have been: its lease ended, by
    /// the caller's clock or by this node's, and the leader before this one may
    /// have looked.
    pub(crate) again: bool,
    /// Which release of its place was the last (`Places::last_release`).
    pub(crate) released: u64,
}

impl ShardState {
    /// The credit lease to renew before `command` holds a Flow for longer, by
    /// extending its lease, as Elixir's `maybe_renew_governance_limit/2`, or by
    /// going on to its next step: only for a governed Flow whose current lease
    /// the command holds, and only once (audit G54), unless its place was given
    /// back since.
    pub(crate) fn unrenewed_extension(
        &self,
        wall: u64,
        command: &FlowCommand,
        partition: &Partition,
    ) -> Option<Renewal> {
        let FlowCommand::Mutate(mutation) = command else {
            return None;
        };
        let (Change::ExtendLease {
            lease_ms, renewed, ..
        }
        | Change::StepContinue {
            lease_ms, renewed, ..
        }) = mutation.change
        else {
            return None;
        };
        let entry = self.hot(&(partition.clone(), mutation.id.clone()))?;
        let lease = entry.record.lease()?;
        let ends = lease.deadline.get();
        let held = mutation.lease_token.as_deref() == Some(lease.token.as_bytes())
            && entry.record.fence().get() == mutation.fence;
        let credit = credit_of(entry.meta.as_deref())?;
        let released = self.places.last_release(&credit.reservation_id);
        if !held || renewed == Some(released) {
            return None;
        }
        let now_ms = mutation.now_ms.unwrap_or(wall);
        Some(Renewal {
            credit: credit.clone(),
            lease_ms,
            now_ms,
            again: released != 0 || ends <= now_ms.max(wall),
            released,
        })
    }

    /// The credits in use of the policies' running limits that route here.
    pub(crate) fn running_credits_in_use(&self) -> Vec<Credit> {
        let mut credits = Vec::new();
        let mut add = |owner: &Owner| {
            for lease in owner.leases.values() {
                credits.extend(lease.active.iter().map(|id| Credit {
                    scope: owner.scope.clone(),
                    shard_id: lease.shard_id,
                    reservation_id: id.clone(),
                }));
            }
        };
        // The cache is ahead of the stored form, and may be all there is.
        let cached = self.limit_owners.values();
        cached
            .filter(|owner| owner.scope.starts_with(RUNNING_SCOPES))
            .for_each(&mut add);
        let from = (Kind::Limit, RUNNING_SCOPES.to_vec());
        self.governance
            .range(from..)
            .take_while(|((kind, scope), _)| {
                *kind == Kind::Limit && scope.starts_with(RUNNING_SCOPES)
            })
            .filter(|((_, scope), _)| !self.limit_owners.contains_key(scope))
            .filter_map(|(_, bytes)| Owner::decode(bytes))
            .for_each(|owner| add(&owner));
        credits
    }

    /// The reservations that running Flows here hold in the running limits
    /// `scopes`. Looks at no other type's Flows.
    pub(crate) fn running_credits_held(&self, scopes: &HashSet<Vec<u8>>) -> Vec<Vec<u8>> {
        let limited = |type_id| {
            let name = self.names.name(type_id);
            name.is_some_and(|name| scopes.contains(&running_scope(name)))
        };
        self.queues
            .iter()
            .filter(|(queue, _)| queue.state_id == STATE_RUNNING && limited(queue.type_id))
            .flat_map(|(_, leases)| leases.iter())
            .filter_map(|(_, &slot)| credit_of(self.records.slot(slot)?.meta.as_deref()))
            .filter(|credit| scopes.contains(&credit.scope))
            .map(|credit| credit.reservation_id.clone())
            .collect()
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
        self.credit_releases.extend(credit_of(meta).cloned());
    }

    /// Queues the credit `held` ran on when its Flow is stored running on
    /// another one: it was taken back from a lost worker.
    pub(super) fn note_taken_back(
        &mut self,
        held: &Entry,
        (record, meta): (&WorkflowRecord, Option<&FlowMeta>),
    ) {
        if held.record.state() != RUNNING || record.state() != RUNNING {
            return;
        }
        let Some(last) = credit_of(held.meta.as_deref()) else {
            return;
        };
        if credit_of(meta).is_some_and(|credit| credit != last) {
            self.credit_releases.push(last.clone());
        }
    }

    /// Whether a release waits for delivery.
    pub(crate) fn has_credit_releases(&self) -> bool {
        !self.credit_releases.is_empty() || self.places.has_releases()
    }

    /// The releases to deliver once this round is durable.
    pub(crate) fn take_credit_releases(&mut self) -> Vec<Credit> {
        let mut releases = std::mem::take(&mut self.credit_releases);
        self.places.add_to(&mut releases);
        releases
    }

    /// Stamps a claimed Flow with its credit in place inside the hot slab with
    /// zero `WorkflowRecord` clone and zero remove/re-insert churn. One that
    /// was `taken_back` gives back the credit it had.
    pub(super) fn stamp_credit_slot(
        &mut self,
        slot: SlotId,
        credit: Credit,
        taken_back: bool,
    ) -> bool {
        let defaults = self.defaults();
        let Some(entry) = self.records.slot_mut(slot) else {
            return false;
        };
        let meta = entry.meta.get_or_insert_with(|| Box::new(defaults));
        let governance = meta.governance.get_or_insert_with(Box::default);
        let last = governance.credit.replace(credit).filter(|_| taken_back);
        self.credit_releases.extend(last);
        true
    }

    /// Stamps a claimed Flow with its credit in place by `(partition, id)`
    /// during `CLAIM_CREDITED` / `RECLAIM_CREDITED` replay; the latter takes
    /// it back.
    pub(super) fn stamp_credit_in_place(
        &mut self,
        (partition, id): (&Partition, &[u8]),
        taken_back: bool,
        credit: Credit,
    ) -> bool {
        let defaults = self.defaults();
        let Some((_, _, entry)) = self.records.hot_slot_kv_mut_ref(partition, id) else {
            return false;
        };
        let meta = entry.meta.get_or_insert_with(|| Box::new(defaults));
        let governance = meta.governance.get_or_insert_with(Box::default);
        let last = governance.credit.replace(credit).filter(|_| taken_back);
        self.credit_releases.extend(last);
        true
    }

    /// Whether `flow_type`'s installed policy configures `indexed_attributes`
    /// (requiring the full `stamp_credit` + `Logged::Put` path to refresh
    /// `meta.indexed_attributes`).
    pub(super) fn has_indexed_attr_policy(&self, flow_type: &[u8]) -> bool {
        self.policy(flow_type)
            .is_some_and(|installed| installed.flags.has_indexed_attrs())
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
        let _replaced = self.put(key.clone(), flow, None);
        true
    }
}
