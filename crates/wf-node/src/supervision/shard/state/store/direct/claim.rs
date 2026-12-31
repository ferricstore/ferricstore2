//! Direct O(1) in-place claim and reclaim inside the shard's hot slab.

use std::sync::Arc;

use wf_application::commands::flow::history::LastLists;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::value::{DomainError, InputField};
use wf_domain::workflow::{self, DirectClaim, Outcome};
use wf_types::identity::RecordId;
use wf_types::version::TimestampMillis;

use super::super::super::attr_index::AttrIndex;
use super::super::super::catalog::{Catalog, catalog_insert_in, catalog_remove_in};
use super::super::super::cold::names::STATE_RUNNING;
use super::super::super::index::{QueueCounters, queue_insert_in, queue_remove_in};
use super::super::super::kept::unnamed::Old;
use super::super::super::records::SlotId;
use super::super::super::tally::Tally;
use super::super::super::{Entry, Key, Map, QueueKey, ShardState, claim::Due, flow_key, valid_id};
use super::missing_error;

/// Arguments for [`ShardState::apply_claim_direct`] and
/// [`ShardState::apply_claim_direct_with`].
#[derive(Clone, Copy)]
pub(in super::super::super) struct ClaimArgs<'a> {
    pub(in super::super::super) slot: Option<SlotId>,
    pub(in super::super::super) now: u64,
    pub(in super::super::super) partition: &'a Partition,
    pub(in super::super::super) id: &'a [u8],
    pub(in super::super::super) expected_state: &'a [u8],
    pub(in super::super::super) worker: &'a [u8],
    pub(in super::super::super) worker_arc: Option<&'a Arc<[u8]>>,
    pub(in super::super::super) token: &'a [u8],
    pub(in super::super::super) lease_ms: u64,
    pub(in super::super::super) reclaim: bool,
}

/// Borrowed arguments for claiming a known hot [`SlotId`] directly with zero
/// `Key` clones or hash-table probes.
#[derive(Clone, Copy)]
pub(in super::super::super) struct ClaimSlotArgs<'a> {
    pub(in super::super::super) slot: SlotId,
    pub(in super::super::super) now: u64,
    pub(in super::super::super) expected_state: &'a [u8],
    pub(in super::super::super) worker: &'a [u8],
    pub(in super::super::super) worker_arc: Option<&'a Arc<[u8]>>,
    pub(in super::super::super) token: &'a [u8],
    pub(in super::super::super) lease_ms: u64,
    pub(in super::super::super) reclaim: bool,
}

struct ClaimIndexes<'a> {
    queues: &'a mut Map<QueueKey, Due>,
    counters: QueueCounters<'a>,
    catalog: &'a mut Catalog,
    attr_index: &'a mut AttrIndex,
    tally: &'a mut Tally,
    lists: &'a LastLists,
    old: &'a mut Old,
}

fn claim_entry_in_place<R>(
    (slot_id, key, entry): (SlotId, &Key, &mut Entry),
    mut indexes: ClaimIndexes<'_>,
    claim: DirectClaim<'_>,
    worker_arc: Option<&Arc<[u8]>>,
    on_changed: impl FnOnce(&Key, u64, &[u8]) -> R,
) -> Result<Option<R>, ServiceError> {
    let old_state_id = entry.state_id;
    let old_updated = entry.record.updated_at().get();
    let old_due = ShardState::queue_due(entry);
    let outcome =
        workflow::claim_in_place(&mut entry.record, claim).map_err(ServiceError::Domain)?;
    if outcome != Outcome::Changed {
        return Ok(None);
    }
    if let Some(due) = old_due {
        let old_queue = QueueKey {
            type_id: entry.type_id,
            state_id: old_state_id,
            priority: entry.priority,
        };
        queue_remove_in(
            indexes.queues,
            &mut indexes.counters,
            old_queue,
            entry.part_id,
            (due, entry.sequence),
            slot_id,
        );
    }
    catalog_remove_in(
        indexes.catalog,
        (entry.type_id, old_state_id, entry.part_id),
        (old_updated, entry.sequence),
    );
    entry.state_id = STATE_RUNNING;
    let cap = entry.history_cap();
    entry.history.push_record_with_worker_arc(
        &entry.record,
        entry.priority,
        entry.meta.as_deref(),
        (&key.0, indexes.lists),
        indexes
            .tally
            .recording_of(cap, old_state_id == STATE_RUNNING),
        worker_arc,
    );
    indexes.old.note(key, entry);
    if let Some(deadline) = entry.record.lease().map(|lease| lease.deadline.get()) {
        let new_queue = QueueKey {
            type_id: entry.type_id,
            state_id: STATE_RUNNING,
            priority: entry.priority,
        };
        queue_insert_in(
            indexes.queues,
            &mut indexes.counters,
            new_queue,
            entry.part_id,
            (deadline, entry.sequence),
            slot_id,
        );
    }
    let new_updated = entry.record.updated_at().get();
    catalog_insert_in(
        indexes.catalog,
        (entry.type_id, STATE_RUNNING, entry.part_id),
        key,
        (new_updated, entry.sequence),
    );
    indexes
        .attr_index
        .move_entry(entry.sequence, old_updated, STATE_RUNNING, new_updated, key);
    Ok(Some(on_changed(
        key,
        entry.record.fence().get(),
        entry.record.run_state().unwrap_or_default(),
    )))
}

impl ShardState {
    /// Claims or reclaims one Flow by known hot [`SlotId`] with zero hash
    /// probes and zero `Key` clones, passing `(&Key, new_fence, run_state)`
    /// to `on_changed`.
    pub(in super::super::super) fn apply_claim_slot_with<R>(
        &mut self,
        args: ClaimSlotArgs<'_>,
        on_changed: impl FnOnce(&Key, u64, &[u8]) -> R,
    ) -> Result<Option<R>, ServiceError> {
        if args.token.is_empty() {
            return Err(ServiceError::Domain(DomainError::EmptyValue(
                InputField::LeaseToken,
            )));
        }
        if self.has_fifo_policy
            && self.records.slot(args.slot).is_some_and(|entry| {
                self.policies
                    .get(entry.record.workflow_type())
                    .is_some_and(|installed| installed.flags.has_fifo())
            })
        {
            let Some(key) = self.records.slot_kv(args.slot).map(|(k, _)| k.clone()) else {
                return Ok(None);
            };
            return self.apply_claim_via_decide(
                ClaimArgs {
                    slot: Some(args.slot),
                    now: args.now,
                    partition: &key.0,
                    id: &key.1,
                    expected_state: args.expected_state,
                    worker: args.worker,
                    worker_arc: args.worker_arc,
                    token: args.token,
                    lease_ms: args.lease_ms,
                    reclaim: args.reclaim,
                },
                on_changed,
            );
        }
        let Some((key, entry)) = self.records.slot_kv_mut(args.slot) else {
            return Ok(None);
        };
        valid_id(&key.1)?;
        claim_entry_in_place(
            (args.slot, key, entry),
            ClaimIndexes {
                queues: &mut self.queues,
                counters: QueueCounters {
                    ready: &mut self.ready,
                    ready_by_priority: &mut self.ready_by_priority,
                    leased: &mut self.leased,
                    leased_by_bucket: &mut self.leased_by_bucket,
                    type_buckets: &mut self.type_buckets,
                    preferred: &mut self.preferred,
                    names: &self.names,
                },
                catalog: &mut self.catalog,
                attr_index: &mut self.attr_index,
                lists: &self.lists,
                tally: &mut self.tally,
                old: &mut self.old,
            },
            DirectClaim {
                id: &key.1,
                now: TimestampMillis::new(args.now),
                expected_state: args.expected_state,
                worker: args.worker,
                token: args.token,
                lease_ms: args.lease_ms,
                reclaim: args.reclaim,
            },
            args.worker_arc,
            on_changed,
        )
    }

    /// Claims or reclaims one Flow directly in place inside the hot slab,
    /// passing `(&Key, new_fence, run_state)` to `on_changed` without cloning.
    pub(in super::super::super) fn apply_claim_direct_with<R>(
        &mut self,
        args: ClaimArgs<'_>,
        on_changed: impl FnOnce(&Key, u64, &[u8]) -> R,
    ) -> Result<Option<R>, ServiceError> {
        if args.token.is_empty() {
            return Err(ServiceError::Domain(DomainError::EmptyValue(
                InputField::LeaseToken,
            )));
        }
        valid_id(args.id)?;
        let found = match args.slot {
            Some(slot_id) => self
                .records
                .slot_kv_mut(slot_id)
                .map(|(key, entry)| (slot_id, key, entry)),
            None => self.records.hot_slot_kv_mut_ref(args.partition, args.id),
        };
        let Some(found) = found else {
            return self.claim_cold_or_missing(args, on_changed);
        };
        if self.has_fifo_policy
            && self
                .policies
                .get(found.2.record.workflow_type())
                .is_some_and(|installed| installed.flags.has_fifo())
        {
            return self.apply_claim_via_decide(args, on_changed);
        }
        claim_entry_in_place(
            found,
            ClaimIndexes {
                queues: &mut self.queues,
                counters: QueueCounters {
                    ready: &mut self.ready,
                    ready_by_priority: &mut self.ready_by_priority,
                    leased: &mut self.leased,
                    leased_by_bucket: &mut self.leased_by_bucket,
                    type_buckets: &mut self.type_buckets,
                    preferred: &mut self.preferred,
                    names: &self.names,
                },
                catalog: &mut self.catalog,
                attr_index: &mut self.attr_index,
                lists: &self.lists,
                tally: &mut self.tally,
                old: &mut self.old,
            },
            DirectClaim {
                id: args.id,
                now: TimestampMillis::new(args.now),
                expected_state: args.expected_state,
                worker: args.worker,
                token: args.token,
                lease_ms: args.lease_ms,
                reclaim: args.reclaim,
            },
            args.worker_arc,
            on_changed,
        )
    }

    /// Claims or reclaims one Flow in place for logged replay.
    pub(in super::super::super) fn apply_claim_direct(
        &mut self,
        args: ClaimArgs<'_>,
    ) -> Result<Outcome, ServiceError> {
        match self.apply_claim_direct_with(args, |_, _, _| ())? {
            Some(()) => Ok(Outcome::Changed),
            None => Ok(Outcome::NotEligible),
        }
    }

    fn claim_cold_or_missing<R>(
        &mut self,
        args: ClaimArgs<'_>,
        on_changed: impl FnOnce(&Key, u64, &[u8]) -> R,
    ) -> Result<Option<R>, ServiceError> {
        if self.records.has_stub_ref(args.partition, args.id) {
            return self.apply_claim_via_decide(args, on_changed);
        }
        Err(missing_error(args.id, args.now, None))
    }

    fn apply_claim_via_decide<R>(
        &mut self,
        args: ClaimArgs<'_>,
        on_changed: impl FnOnce(&Key, u64, &[u8]) -> R,
    ) -> Result<Option<R>, ServiceError> {
        let claim = wf_domain::claim::Claim {
            expected_state: args.expected_state.to_vec(),
            worker: args.worker.to_vec(),
            token: wf_domain::lease::LeaseToken::from_slice(args.token)
                .map_err(ServiceError::Domain)?,
            lease_ms: args.lease_ms,
        };
        let operation = if args.reclaim {
            wf_domain::workflow::Operation::Reclaim(claim)
        } else {
            wf_domain::workflow::Operation::Claim(claim)
        };
        let command = wf_domain::workflow::CommittedCommand {
            id: RecordId::new(args.id.to_vec()).map_err(|_| ServiceError::InvalidId)?,
            now: TimestampMillis::new(args.now),
            operation,
        };
        let key = flow_key(args.partition.clone(), args.id.to_vec());
        if self.decide(key.clone(), &command, None)? != Outcome::Changed {
            return Ok(None);
        }
        let Some((stored, entry)) = self.hot_kv(&key) else {
            return Ok(None);
        };
        Ok(Some(on_changed(
            stored,
            entry.record.fence().get(),
            entry.record.run_state().unwrap_or_default(),
        )))
    }
}
