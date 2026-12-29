//! Shared helpers, delta WAL replay dispatch, and in-place direct handlers
//! for `EXTEND_LEASE` and `STEP_CONTINUE`.

use wf_application::commands::flow::history;
use wf_application::commands::flow::record::{FlowMeta, RETAINED_ERROR, Retained};
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::value::{DomainError, InputField};
use wf_domain::workflow::{self, DirectExtendLease, DirectStepContinue, FlowValue, Outcome};
use wf_types::version::{Fence, TimestampMillis};

use super::super::super::super::command::RoundLog;
use super::super::super::catalog::{catalog_insert_in, catalog_remove_in};
use super::super::super::cold::names::STATE_RUNNING;
use super::super::super::index::queue_move_running_in;
use super::super::super::records::SlotId;
use super::super::super::{Entry, Key, QueueKey, ShardState, flow_key, valid_id};
use super::missing_error;

/// Result of attempting a direct in-place lifecycle mutation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super::super) enum DirectAttempt<T> {
    /// Applied directly in place (and logged to `RoundLog` if changed).
    Applied(T),
    /// Direct preconditions not met; nothing mutated or logged — fall back to
    /// the full `try_mutate` path.
    Fallback,
}

/// Whether `meta` holds only default/error-version/retained state with no
/// side-effecting hooks (governance, lineage, attributes, deadlines, custom
/// retention/history caps, or placed disk values). `moves` is `true` for
/// state-moving mutations that must reset `meta.releases` to `0` via an
/// after-image record.
pub(super) fn is_plain_meta(meta: &FlowMeta, shard_retention_ms: u64, moves: bool) -> bool {
    meta.parent_flow_id.is_none()
        && meta.child_groups.is_empty()
        && meta.governance.is_none()
        && meta.max_active_ms.is_none()
        && meta.retention_ttl_ms == shard_retention_ms
        && meta.ttl_ms.is_none()
        && meta.attributes.is_empty()
        && meta.state_meta.is_empty()
        && meta.values.is_empty()
        && meta.value_refs.is_empty()
        && meta.payload_ref.is_none()
        && (!moves || meta.releases == 0)
        && meta.placed.is_empty()
        && meta.history_max_events == history::default_cap()
}

/// Updates `entry.meta`'s `error_version` (and retains any replaced error)
/// after an in-place mutation that wrote a new `Some(error)`. Returns whether
/// an old error was retained (so the shard can account for kept memory).
pub(super) fn record_error_meta(
    entry: &mut Entry,
    replaced: Option<FlowValue>,
    shard_retention_ms: u64,
) -> bool {
    let version = entry.record.version();
    let meta = entry.meta.get_or_insert_with(|| {
        Box::new(FlowMeta {
            retention_ttl_ms: shard_retention_ms,
            ..FlowMeta::default()
        })
    });
    let prev_version = meta.error_version;
    let mut retained_old = false;
    if let Some(old) = replaced
        && prev_version != 0
    {
        match old {
            FlowValue::Bytes(bytes) => {
                meta.retained.insert(
                    (RETAINED_ERROR, Vec::new(), prev_version),
                    Retained::Bytes(bytes),
                );
                retained_old = true;
            }
            FlowValue::OnDisk(_) => {
                meta.retain_value((RETAINED_ERROR, b"", prev_version), &old);
                retained_old = true;
            }
        }
    }
    meta.error_version = version;
    retained_old
}

/// Arguments for [`ShardState::apply_extend_lease_direct`].
#[derive(Clone, Copy)]
pub(in super::super::super) struct ExtendLeaseArgs<'a> {
    pub(in super::super::super) now: u64,
    pub(in super::super::super) partition: &'a Partition,
    pub(in super::super::super) id: &'a [u8],
    pub(in super::super::super) token: &'a [u8],
    pub(in super::super::super) fence: u64,
    pub(in super::super::super) lease_ms: u64,
    pub(in super::super::super) replay: bool,
}

/// Arguments for [`ShardState::apply_step_continue_direct`].
#[derive(Clone, Copy)]
pub(in super::super::super) struct StepContinueArgs<'a> {
    pub(in super::super::super) now: u64,
    pub(in super::super::super) partition: &'a Partition,
    pub(in super::super::super) id: &'a [u8],
    pub(in super::super::super) from: &'a [u8],
    pub(in super::super::super) to: &'a [u8],
    pub(in super::super::super) token: &'a [u8],
    pub(in super::super::super) fence: u64,
    pub(in super::super::super) lease_ms: u64,
    pub(in super::super::super) worker: Option<&'a [u8]>,
    pub(in super::super::super) replay: bool,
}

impl ShardState {
    fn move_running_indexes(
        &mut self,
        (type_id, part_id, priority): (u32, u32, u8),
        slot_id: SlotId,
        key: &Key,
        (old_due, old_updated, old_seq): (Option<u64>, u64, u64),
        (new_deadline, new_updated, new_seq): (u64, u64, u64),
    ) {
        let queue = QueueKey {
            type_id,
            state_id: super::super::super::cold::names::STATE_RUNNING,
            priority,
        };
        queue_move_running_in(
            &mut self.queues,
            (&mut self.type_buckets, &mut self.preferred),
            queue,
            part_id,
            (old_due.map(|due| (due, old_seq)), (new_deadline, new_seq)),
            slot_id,
        );
        catalog_remove_in(
            &mut self.catalog,
            (type_id, STATE_RUNNING, part_id),
            (old_updated, old_seq),
        );
        catalog_insert_in(
            &mut self.catalog,
            (type_id, STATE_RUNNING, part_id),
            key,
            (new_updated, new_seq),
        );
    }

    /// Extends a running Flow's lease directly in place inside the hot slab,
    /// updating only the deadline slot, catalog timestamp, attribute index,
    /// and history, and logging a ~55-byte `EXTEND_LEASE` delta WAL record.
    pub(in super::super::super) fn apply_extend_lease_direct(
        &mut self,
        args: ExtendLeaseArgs<'_>,
        log: Option<&mut RoundLog>,
    ) -> Result<DirectAttempt<Outcome>, ServiceError> {
        if args.token.is_empty() {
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
            && entry
                .meta
                .as_deref()
                .is_some_and(|meta| !meta.attributes.is_empty())
            && self
                .policies
                .get(entry.record.workflow_type())
                .is_some_and(|installed| installed.flags.has_indexed_attrs())
        {
            return Ok(DirectAttempt::Fallback);
        }
        let old_updated = entry.record.updated_at().get();
        let old_due = Self::queue_due(entry);
        let outcome = workflow::extend_lease_in_place(
            &mut entry.record,
            DirectExtendLease {
                id: args.id,
                now: TimestampMillis::new(args.now),
                token: args.token,
                fence: Fence::new(args.fence),
                lease_ms: args.lease_ms,
            },
        )
        .map_err(ServiceError::Domain)?;
        if outcome != Outcome::Changed {
            return Ok(DirectAttempt::Applied(outcome));
        }
        let key: Key = key.clone();
        if let Some(log) = log {
            log.push_extend_lease_raw(
                args.now,
                &key.0,
                &key.1,
                args.token,
                args.fence,
                args.lease_ms,
            );
        }
        let type_id = entry.type_id;
        let part_id = entry.part_id;
        let priority = entry.priority;
        let sequence = entry.sequence;
        let new_deadline = entry
            .record
            .lease()
            .map_or(args.now, |lease| lease.deadline.get());
        let new_updated = entry.record.updated_at().get();
        let cap = entry
            .meta
            .as_deref()
            .map_or_else(history::default_cap, |meta| meta.history_max_events);
        entry.history.push_record(
            &entry.record,
            priority,
            entry.meta.as_deref(),
            (&key.0, &self.lists),
            self.tally.recording(cap),
        );
        self.move_running_indexes(
            (type_id, part_id, priority),
            slot_id,
            &key,
            (old_due, old_updated, sequence),
            (new_deadline, new_updated, sequence),
        );
        self.attr_index
            .move_entry(sequence, old_updated, STATE_RUNNING, new_updated, &key);
        Ok(DirectAttempt::Applied(Outcome::Changed))
    }

    /// Continues a running Flow to its next logical state directly in place
    /// inside the hot slab, logging a compact `STEP_CONTINUE` delta WAL record.
    pub(in super::super::super) fn apply_step_continue_direct(
        &mut self,
        args: StepContinueArgs<'_>,
        log: Option<&mut RoundLog>,
    ) -> Result<DirectAttempt<Outcome>, ServiceError> {
        if args.token.is_empty() {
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
                .is_some_and(|meta| !is_plain_meta(meta, self.retention_ms, true))
                || self
                    .policies
                    .get(entry.record.workflow_type())
                    .is_some_and(|installed| installed.flags.blocks_direct_transition()))
        {
            return Ok(DirectAttempt::Fallback);
        }
        let old_updated = entry.record.updated_at().get();
        let old_due = Self::queue_due(entry);
        let old_sequence = entry.sequence;
        let entered = args.from != args.to;
        let outcome = workflow::step_continue_in_place(
            &mut entry.record,
            DirectStepContinue {
                id: args.id,
                now: TimestampMillis::new(args.now),
                from: args.from,
                to: args.to,
                token: args.token,
                fence: Fence::new(args.fence),
                lease_ms: args.lease_ms,
                worker: args.worker,
            },
        )
        .map_err(ServiceError::Domain)?;
        if outcome != Outcome::Changed {
            return Ok(DirectAttempt::Applied(outcome));
        }
        let key: Key = key.clone();
        if let Some(log) = log {
            log.push_step_continue_raw(
                args.now,
                &key.0,
                &key.1,
                (args.from, args.to, args.token),
                (args.fence, args.lease_ms, args.worker),
            );
        }
        let type_id = entry.type_id;
        let part_id = entry.part_id;
        let priority = entry.priority;
        let new_sequence = if entered {
            let seq = self.next_sequence;
            self.next_sequence = self.next_sequence.saturating_add(1);
            entry.sequence = seq;
            seq
        } else {
            old_sequence
        };
        let new_deadline = entry
            .record
            .lease()
            .map_or(args.now, |lease| lease.deadline.get());
        let new_updated = entry.record.updated_at().get();
        entry.history.push_record(
            &entry.record,
            priority,
            entry.meta.as_deref(),
            (&key.0, &self.lists),
            self.tally.recording(history::default_cap()),
        );
        self.move_running_indexes(
            (type_id, part_id, priority),
            slot_id,
            &key,
            (old_due, old_updated, old_sequence),
            (new_deadline, new_updated, new_sequence),
        );
        Ok(DirectAttempt::Applied(Outcome::Changed))
    }
}
