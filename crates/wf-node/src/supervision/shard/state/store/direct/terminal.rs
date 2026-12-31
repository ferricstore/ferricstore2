//! In-place direct handlers for terminal workflow mutations: `FAIL` and
//! `CANCEL`, each logging a compact delta WAL record and scheduling retention
//! and cold demotion without copying the Flow's payload.

use wf_application::commands::flow::history;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::value::{DomainError, InputField};
use wf_domain::workflow::{self, DirectCancel, DirectFail, FlowValue, Outcome};
use wf_types::version::{Fence, TimestampMillis};

use super::super::super::super::command::RoundLog;
use super::super::super::catalog::{catalog_insert_in, catalog_remove_in};
use super::super::super::cold::names::{STATE_CANCELLED, STATE_FAILED};
use super::super::super::index::{QueueCounters, queue_remove_in};
use super::super::super::records::SlotId;
use super::super::super::{Key, QueueKey, ShardState, flow_key, valid_id};
use super::lifecycle::{DirectAttempt, is_plain_meta, record_error_meta};
use super::missing_error;

/// Arguments for [`ShardState::apply_fail_direct`].
pub(in super::super::super) struct FailArgs<'a> {
    pub(in super::super::super) now: u64,
    pub(in super::super::super) partition: &'a Partition,
    pub(in super::super::super) id: &'a [u8],
    pub(in super::super::super) token: &'a [u8],
    pub(in super::super::super) fence: u64,
    pub(in super::super::super) error: Option<Vec<u8>>,
    pub(in super::super::super) replay: bool,
}

/// Arguments for [`ShardState::apply_cancel_direct`].
pub(in super::super::super) struct CancelArgs<'a> {
    pub(in super::super::super) now: u64,
    pub(in super::super::super) partition: &'a Partition,
    pub(in super::super::super) id: &'a [u8],
    pub(in super::super::super) fence: u64,
    pub(in super::super::super) token: Option<&'a [u8]>,
    pub(in super::super::super) expected_state: Option<&'a [u8]>,
    pub(in super::super::super) expected_version: Option<u64>,
    pub(in super::super::super) reason: Option<Vec<u8>>,
    pub(in super::super::super) replay: bool,
}

#[derive(Clone, Copy)]
struct TerminalIndexUpdate {
    slot_id: SlotId,
    type_id: u32,
    old_state_id: u32,
    new_state_id: u32,
    part_id: u32,
    priority: u8,
    sequence: u64,
    old_due: Option<u64>,
    old_updated: u64,
    updated: u64,
    retained_old: bool,
}

impl ShardState {
    fn finish_terminal_indexes(&mut self, key: &Key, info: TerminalIndexUpdate) {
        if let Some(due) = info.old_due {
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
                QueueKey {
                    type_id: info.type_id,
                    state_id: info.old_state_id,
                    priority: info.priority,
                },
                info.part_id,
                (due, info.sequence),
                info.slot_id,
            );
        }
        catalog_remove_in(
            &mut self.catalog,
            (info.type_id, info.old_state_id, info.part_id),
            (info.old_updated, info.sequence),
        );
        catalog_insert_in(
            &mut self.catalog,
            (info.type_id, info.new_state_id, info.part_id),
            key,
            (info.updated, info.sequence),
        );
        self.removals.insert(
            (
                info.updated.saturating_add(self.retention_ms),
                info.sequence,
            ),
            key.clone(),
        );
        self.cold.demote.push_back(key.clone());
        if info.retained_old {
            self.kept_new(key);
        }
    }

    /// Fails one running Flow directly in place inside the hot slab, logging a
    /// compact `FAIL` delta WAL record instead of a full after-image.
    pub(in super::super::super) fn apply_fail_direct(
        &mut self,
        args: FailArgs<'_>,
        log: Option<&mut RoundLog>,
    ) -> Result<DirectAttempt<Outcome>, ServiceError> {
        if args.token.is_empty() {
            return Err(ServiceError::Domain(DomainError::EmptyValue(
                InputField::LeaseToken,
            )));
        }
        valid_id(args.id)?;
        if !args.replay && self.any_overdue(args.now) {
            return Ok(DirectAttempt::Fallback);
        }
        if args.replay && self.records.has_stub_ref(args.partition, args.id) {
            let key = flow_key(args.partition.clone(), args.id.to_vec());
            self.warm(&key)?;
        }
        let Some((slot_id, key, entry)) = self.records.hot_slot_kv_mut_ref(args.partition, args.id)
        else {
            if self.records.has_stub_ref(args.partition, args.id) {
                return Ok(DirectAttempt::Fallback);
            }
            return Err(missing_error(args.id, args.now, Some(args.fence)));
        };
        if !args.replay
            && (entry
                .meta
                .as_deref()
                .is_some_and(|meta| !is_plain_meta(meta, self.retention_ms, false))
                || self
                    .policies
                    .get(entry.record.workflow_type())
                    .is_some_and(|installed| installed.flags.blocks_direct_terminal()))
        {
            return Ok(DirectAttempt::Fallback);
        }
        let old_state_id = entry.state_id;
        let old_updated = entry.record.updated_at().get();
        let old_due = Self::queue_due(entry);
        let has_new_error = args.error.is_some();
        let (outcome, replaced) = workflow::fail_in_place(
            &mut entry.record,
            DirectFail {
                id: args.id,
                now: TimestampMillis::new(args.now),
                token: args.token,
                fence: Fence::new(args.fence),
                error: args.error,
            },
        )
        .map_err(ServiceError::Domain)?;
        if outcome != Outcome::Changed {
            return Ok(DirectAttempt::Applied(outcome));
        }
        let key: Key = key.clone();
        if let Some(log) = log {
            log.push_fail_raw(
                args.now,
                &key.0,
                &key.1,
                args.token,
                args.fence,
                entry.record.error().and_then(FlowValue::bytes),
            );
        }
        let retained_old = has_new_error && record_error_meta(entry, replaced, self.retention_ms);
        entry.state_id = STATE_FAILED;
        let updated = entry.record.updated_at().get();
        entry.history.push_record(
            &entry.record,
            entry.priority,
            entry.meta.as_deref(),
            (&key.0, &self.lists),
            self.tally.recording(history::default_cap()),
        );
        self.old.note(&key, entry);
        let info = TerminalIndexUpdate {
            slot_id,
            type_id: entry.type_id,
            old_state_id,
            new_state_id: STATE_FAILED,
            part_id: entry.part_id,
            priority: entry.priority,
            sequence: entry.sequence,
            old_due,
            old_updated,
            updated,
            retained_old,
        };
        self.finish_terminal_indexes(&key, info);
        Ok(DirectAttempt::Applied(Outcome::Changed))
    }

    /// Cancels one non-terminal Flow directly in place inside the hot slab,
    /// logging a compact `CANCEL` delta WAL record instead of a full image.
    pub(in super::super::super) fn apply_cancel_direct(
        &mut self,
        args: CancelArgs<'_>,
        log: Option<&mut RoundLog>,
    ) -> Result<DirectAttempt<Outcome>, ServiceError> {
        if args.token.is_some_and(<[u8]>::is_empty) {
            return Err(ServiceError::Domain(DomainError::EmptyValue(
                InputField::LeaseToken,
            )));
        }
        valid_id(args.id)?;
        if args.replay && self.records.has_stub_ref(args.partition, args.id) {
            let key = flow_key(args.partition.clone(), args.id.to_vec());
            self.warm(&key)?;
        }
        let Some((slot_id, key, entry)) = self.records.hot_slot_kv_mut_ref(args.partition, args.id)
        else {
            if self.records.has_stub_ref(args.partition, args.id) {
                return Ok(DirectAttempt::Fallback);
            }
            return Err(missing_error(args.id, args.now, Some(args.fence)));
        };
        if !args.replay
            && (entry
                .meta
                .as_deref()
                .is_some_and(|meta| !is_plain_meta(meta, self.retention_ms, false))
                || self
                    .policies
                    .get(entry.record.workflow_type())
                    .is_some_and(|installed| installed.flags.blocks_direct_terminal()))
        {
            return Ok(DirectAttempt::Fallback);
        }
        let old_state_id = entry.state_id;
        let old_updated = entry.record.updated_at().get();
        let old_due = Self::queue_due(entry);
        let has_new_reason = args.reason.is_some();
        let (outcome, replaced) = workflow::cancel_in_place(
            &mut entry.record,
            DirectCancel {
                id: args.id,
                now: TimestampMillis::new(args.now),
                fence: Fence::new(args.fence),
                token: args.token,
                expected_state: args.expected_state,
                expected_version: args.expected_version,
                reason: args.reason,
            },
        )
        .map_err(ServiceError::Domain)?;
        if outcome != Outcome::Changed {
            return Ok(DirectAttempt::Applied(outcome));
        }
        let key: Key = key.clone();
        if let Some(log) = log {
            log.push_cancel_raw(
                args.now,
                &key.0,
                &key.1,
                args.fence,
                args.token,
                entry.record.error().and_then(FlowValue::bytes),
            );
        }
        let retained_old = has_new_reason && record_error_meta(entry, replaced, self.retention_ms);
        entry.state_id = STATE_CANCELLED;
        let updated = entry.record.updated_at().get();
        entry.history.push_record(
            &entry.record,
            entry.priority,
            entry.meta.as_deref(),
            (&key.0, &self.lists),
            self.tally.recording(history::default_cap()),
        );
        self.old.note(&key, entry);
        let info = TerminalIndexUpdate {
            slot_id,
            type_id: entry.type_id,
            old_state_id,
            new_state_id: STATE_CANCELLED,
            part_id: entry.part_id,
            priority: entry.priority,
            sequence: entry.sequence,
            old_due,
            old_updated,
            updated,
            retained_old,
        };
        self.finish_terminal_indexes(&key, info);
        Ok(DirectAttempt::Applied(Outcome::Changed))
    }
}
