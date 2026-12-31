//! In-place direct completion inside `records`'s slab without `take_entry` /
//! `insert`, `capture_old`, or intermediate `Logged` clones.

use wf_application::commands::flow::history;
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::value::{DomainError, InputField};
use wf_domain::workflow::{self, DirectComplete, FlowValue, Outcome};
use wf_types::identity::RecordId;
use wf_types::version::{Fence, TimestampMillis};

use super::super::super::super::command::RoundLog;
use super::super::super::catalog::{catalog_insert_in, catalog_remove_in};
use super::super::super::cold::names::{STATE_COMPLETED, STATE_RUNNING};
use super::super::super::index::{QueueCounters, queue_remove_in};
use super::super::super::{Key, QueueKey, ShardState, flow_key, valid_id};
use super::lifecycle::DirectAttempt;
use super::missing_error;

/// Arguments for [`ShardState::apply_complete_direct`].
pub(in super::super::super) struct CompleteArgs<'a> {
    pub(in super::super::super) now: u64,
    pub(in super::super::super) partition: &'a Partition,
    pub(in super::super::super) id: &'a [u8],
    pub(in super::super::super) token: &'a [u8],
    pub(in super::super::super) fence: u64,
    pub(in super::super::super) result: Option<Vec<u8>>,
}

impl ShardState {
    /// Attempts to complete one hot plain/credit-only Flow directly in place
    /// for `FLOW.COMPLETE` / atomic `FLOW.COMPLETE_MANY`, returning `Fallback`
    /// without mutating anything when preconditions are not met.
    pub(in super::super::super) fn try_complete_direct(
        &mut self,
        args: &CompleteArgs<'_>,
        log: Option<&mut RoundLog>,
    ) -> Result<DirectAttempt<Outcome>, ServiceError> {
        if args.token.is_empty() {
            return Err(ServiceError::Domain(DomainError::EmptyValue(
                InputField::LeaseToken,
            )));
        }
        valid_id(args.id)?;
        if self.any_overdue(args.now) || args.result.is_some() {
            return Ok(DirectAttempt::Fallback);
        }
        let Some((slot_id, key, entry)) = self.records.hot_slot_kv_mut_ref(args.partition, args.id)
        else {
            if self.records.has_stub_ref(args.partition, args.id) {
                return Ok(DirectAttempt::Fallback);
            }
            return Err(missing_error(args.id, args.now, Some(args.fence)));
        };
        let is_laned = self.has_fifo_policy
            && self
                .policies
                .get(entry.record.workflow_type())
                .is_some_and(|installed| installed.flags.has_fifo());
        if is_laned
            || entry
                .meta
                .as_deref()
                .is_some_and(|meta| !meta.is_direct_complete_default(self.retention_ms))
        {
            return Ok(DirectAttempt::Fallback);
        }
        let old_state_id = entry.state_id;
        let old_updated = entry.record.updated_at().get();
        let old_due = Self::queue_due(entry);
        let outcome = workflow::complete_in_place(
            &mut entry.record,
            DirectComplete {
                id: args.id,
                now: TimestampMillis::new(args.now),
                token: args.token,
                fence: Fence::new(args.fence),
                result: None,
            },
        )
        .map_err(ServiceError::Domain)?;
        if outcome != Outcome::Changed {
            return Ok(DirectAttempt::Applied(outcome));
        }
        let key: Key = key.clone();
        if let Some(log) = log {
            log.push_complete_raw(args.now, &key.0, &key.1, args.token, args.fence, None);
        }
        self.finish_complete_direct(slot_id, key, old_state_id, old_updated, old_due);
        Ok(DirectAttempt::Applied(Outcome::Changed))
    }

    /// Completes one Flow directly in place inside the hot slab with a single
    /// hash lookup and zero `take_entry` / `insert` churn. When `log` is
    /// `Some`, encodes the WAL record straight into `log`'s flat slab.
    pub(in super::super::super) fn apply_complete_direct(
        &mut self,
        args: CompleteArgs<'_>,
        log: Option<&mut RoundLog>,
    ) -> Result<Outcome, ServiceError> {
        if args.token.is_empty() {
            return Err(ServiceError::Domain(DomainError::EmptyValue(
                InputField::LeaseToken,
            )));
        }
        valid_id(args.id)?;
        let Some((slot_id, key, entry)) = self.records.hot_slot_kv_mut_ref(args.partition, args.id)
        else {
            return self.complete_cold_or_missing(args, log);
        };
        let is_laned = self.has_fifo_policy
            && self
                .policies
                .get(entry.record.workflow_type())
                .is_some_and(|installed| installed.flags.has_fifo());
        if is_laned
            || entry
                .meta
                .as_deref()
                .is_some_and(|meta| !meta.is_direct_complete_default(self.retention_ms))
            || args
                .result
                .as_ref()
                .is_some_and(|bytes| bytes.len() > 64 * 1024)
        {
            return self.apply_complete_via_decide(args, log);
        }
        let old_state_id = entry.state_id;
        let old_updated = entry.record.updated_at().get();
        let old_due = Self::queue_due(entry);
        let outcome = workflow::complete_in_place(
            &mut entry.record,
            DirectComplete {
                id: args.id,
                now: TimestampMillis::new(args.now),
                token: args.token,
                fence: Fence::new(args.fence),
                result: args.result,
            },
        )
        .map_err(ServiceError::Domain)?;
        if outcome != Outcome::Changed {
            return Ok(outcome);
        }
        let key: Key = key.clone();
        if let Some(log) = log {
            log.push_complete_raw(
                args.now,
                &key.0,
                &key.1,
                args.token,
                args.fence,
                entry.record.result().and_then(FlowValue::bytes),
            );
        }
        self.finish_complete_direct(slot_id, key, old_state_id, old_updated, old_due);
        Ok(Outcome::Changed)
    }

    fn finish_complete_direct(
        &mut self,
        slot_id: super::super::super::records::SlotId,
        key: Key,
        old_state_id: u32,
        old_updated: u64,
        old_due: Option<u64>,
    ) {
        let Some(entry) = self.records.slot_mut(slot_id) else {
            return;
        };
        if let Some(due) = old_due {
            let old_queue = QueueKey {
                type_id: entry.type_id,
                state_id: old_state_id,
                priority: entry.priority,
            };
            queue_remove_in(
                &mut self.queues,
                &mut QueueCounters {
                    ready: &mut self.ready,
                    ready_by_priority: &mut self.ready_by_priority,
                    leased: &mut self.leased,
                    leased_by_bucket: &mut self.leased_by_bucket,
                    type_buckets: &mut self.type_buckets,
                    preferred: &mut self.preferred,
                    names: &self.names,
                },
                old_queue,
                entry.part_id,
                (due, entry.sequence),
                slot_id,
            );
        }
        catalog_remove_in(
            &mut self.catalog,
            (entry.type_id, old_state_id, entry.part_id),
            (old_updated, entry.sequence),
        );
        entry.state_id = STATE_COMPLETED;
        entry.history.push_record(
            &entry.record,
            entry.priority,
            entry.meta.as_deref(),
            (&key.0, &self.lists),
            self.tally.recording(history::default_cap()),
        );
        self.old.note(&key, entry);
        let updated = entry.record.updated_at().get();
        let (sequence, type_id, part_id) = (entry.sequence, entry.type_id, entry.part_id);
        let credit = (old_state_id == STATE_RUNNING)
            .then(|| {
                entry
                    .meta
                    .as_deref()
                    .and_then(|meta| meta.governance.as_deref())
                    .and_then(|governance| governance.credit.clone())
            })
            .flatten();
        let has_parent = entry
            .meta
            .as_deref()
            .is_some_and(|meta| meta.parent_flow_id.is_some());
        if let Some(credit) = credit {
            self.credit_releases.push(credit);
        }
        if has_parent
            && let Some(child_event) = self.records.slot(slot_id).and_then(|entry| {
                self.build_child_event(&key, &entry.record, entry.meta.as_deref())
            })
        {
            self.child_events.push(child_event);
        }
        catalog_insert_in(
            &mut self.catalog,
            (type_id, STATE_COMPLETED, part_id),
            &key,
            (updated, sequence),
        );
        self.removals.insert(
            (updated.saturating_add(self.retention_ms), sequence),
            key.clone(),
        );
        self.cold.demote.push_back(key);
    }

    fn complete_cold_or_missing(
        &mut self,
        args: CompleteArgs<'_>,
        log: Option<&mut RoundLog>,
    ) -> Result<Outcome, ServiceError> {
        if self.records.has_stub_ref(args.partition, args.id) {
            return self.apply_complete_via_decide(args, log);
        }
        Err(missing_error(args.id, args.now, Some(args.fence)))
    }

    fn apply_complete_via_decide(
        &mut self,
        args: CompleteArgs<'_>,
        log: Option<&mut RoundLog>,
    ) -> Result<Outcome, ServiceError> {
        let result = args.result.as_ref().map_or(0, Vec::len);
        let terminal = wf_domain::workflow::Terminal {
            guard: wf_domain::lease::LeaseGuard {
                token: wf_domain::lease::LeaseToken::from_slice(args.token)
                    .map_err(ServiceError::Domain)?,
                fence: Fence::new(args.fence),
            },
            payload: None,
            value: args.result,
        };
        let command = wf_domain::workflow::CommittedCommand {
            id: RecordId::new(args.id.to_vec()).map_err(|_| ServiceError::InvalidId)?,
            now: TimestampMillis::new(args.now),
            operation: wf_domain::workflow::Operation::Complete(terminal),
        };
        let key = flow_key(args.partition.clone(), args.id.to_vec());
        if log.is_some() && result > 0 {
            self.warm(&key)?;
            // A parent is logged whole when it closes its children.
            let parent = |meta: &FlowMeta| !meta.child_groups.is_empty();
            if let Some(entry) = self
                .hot(&key)
                .filter(|entry| entry.meta.as_deref().is_some_and(parent))
            {
                self.fits_with(&key, entry, result)?;
            }
        }
        let outcome = self.decide(key.clone(), &command, None)?;
        if outcome == Outcome::Changed
            && let Some(log) = log
        {
            let result = self
                .hot(&key)
                .and_then(|entry| entry.record.result())
                .and_then(FlowValue::bytes);
            log.push_complete_raw(
                args.now,
                args.partition,
                args.id,
                args.token,
                args.fence,
                result,
            );
        }
        Ok(outcome)
    }
}
