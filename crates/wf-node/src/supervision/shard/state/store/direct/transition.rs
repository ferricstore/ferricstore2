//! In-place direct handlers for non-terminal state-changing workflow mutations:
//! `TRANSITION` and `RETRY` (each logging compact delta WAL records and
//! emitting coalesced waiter arrivals when live).

use std::sync::Arc;

use wf_application::commands::flow::history::{self, HistoryEvent, LastLists};
use wf_application::commands::flow::policy::{Installed, PolicyFlags};
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::history::RetryHistory;
use wf_domain::policy::RetryPolicy;
use wf_domain::retry::RetryDecision;
use wf_domain::value::{DomainError, InputField};
use wf_domain::workflow::{
    self, DirectRetry, DirectRetryOutcome, DirectTransition, FlowValue, MAX_EXACT_MILLIS, Outcome,
};
use wf_types::version::{Fence, TimestampMillis};

use super::super::super::super::command::RoundLog;
use super::super::super::catalog::{catalog_insert_in, catalog_remove_in};
use super::super::super::fifo;
use super::super::super::index::{QueueCounters, queue_insert_in, queue_remove_in};
use super::super::super::records::SlotId;
use super::super::super::tally::Recording;
use super::super::super::{Entry, Key, Map, QueueKey, ShardState, flow_key, valid_id};
use super::lifecycle::{DirectAttempt, is_plain_meta, record_error_meta};
use super::missing_error;

/// Arguments for [`ShardState::apply_transition_direct`].
#[derive(Clone, Copy)]
pub(in super::super::super) struct TransitionArgs<'a> {
    pub(in super::super::super) now: u64,
    pub(in super::super::super) partition: &'a Partition,
    pub(in super::super::super) id: &'a [u8],
    pub(in super::super::super) from: &'a [u8],
    pub(in super::super::super) to: &'a [u8],
    pub(in super::super::super) fence: u64,
    pub(in super::super::super) token: Option<&'a [u8]>,
    pub(in super::super::super) run_at: Option<u64>,
    pub(in super::super::super) replay: bool,
}

/// Arguments for [`ShardState::apply_retry_direct`].
pub(in super::super::super) struct RetryArgs<'a> {
    pub(in super::super::super) now: u64,
    pub(in super::super::super) partition: &'a Partition,
    pub(in super::super::super) id: &'a [u8],
    pub(in super::super::super) token: &'a [u8],
    pub(in super::super::super) fence: u64,
    pub(in super::super::super) explicit_run_at: Option<u64>,
    pub(in super::super::super) committed_run_at: Option<u64>,
    pub(in super::super::super) error: Option<Vec<u8>>,
    pub(in super::super::super) replay: bool,
}

#[derive(Clone, Copy)]
pub(in super::super::super) struct NonTerminalMove {
    pub(in super::super::super) slot_id: SlotId,
    pub(in super::super::super) type_id: u32,
    pub(in super::super::super) part_id: u32,
    pub(in super::super::super) priority: u8,
    pub(in super::super::super) old_state_id: u32,
    pub(in super::super::super) new_state_id: u32,
    pub(in super::super::super) old_due: Option<u64>,
    pub(in super::super::super) new_due: Option<u64>,
    pub(in super::super::super) old_updated: u64,
    pub(in super::super::super) new_updated: u64,
    pub(in super::super::super) old_sequence: u64,
    pub(in super::super::super) new_sequence: u64,
}

impl ShardState {
    pub(in super::super::super) fn move_nonterminal_indexes(
        &mut self,
        key: &Key,
        mv: NonTerminalMove,
    ) {
        if let Some(due) = mv.old_due {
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
                    type_id: mv.type_id,
                    state_id: mv.old_state_id,
                    priority: mv.priority,
                },
                mv.part_id,
                (due, mv.old_sequence),
                mv.slot_id,
            );
        }
        if let Some(due) = mv.new_due {
            queue_insert_in(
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
                    type_id: mv.type_id,
                    state_id: mv.new_state_id,
                    priority: mv.priority,
                },
                mv.part_id,
                (due, mv.new_sequence),
                mv.slot_id,
            );
        }
        catalog_remove_in(
            &mut self.catalog,
            (mv.type_id, mv.old_state_id, mv.part_id),
            (mv.old_updated, mv.old_sequence),
        );
        catalog_insert_in(
            &mut self.catalog,
            (mv.type_id, mv.new_state_id, mv.part_id),
            key,
            (mv.new_updated, mv.new_sequence),
        );
    }

    /// Transitions one Flow directly in place inside the hot slab, keeping
    /// `entry.meta` untouched (`None` stays `None`), logging a compact
    /// `TRANSITION` delta WAL record, and emitting a coalesced arrival.
    pub(in super::super::super) fn apply_transition_direct(
        &mut self,
        args: TransitionArgs<'_>,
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
            && !direct_eligible(entry, (self.retention_ms, true), &self.policies, |flags| {
                flags.blocks_direct_transition()
            })
        {
            return Ok(DirectAttempt::Fallback);
        }
        let old_state_id = entry.state_id;
        let old_updated = entry.record.updated_at().get();
        let old_due = Self::queue_due(entry);
        let old_sequence = entry.sequence;
        let entered = fifo::logical_state(&entry.record) != args.to;
        let outcome = workflow::transition_in_place(
            &mut entry.record,
            DirectTransition {
                id: args.id,
                now: TimestampMillis::new(args.now),
                from: args.from,
                to: args.to,
                fence: Fence::new(args.fence),
                token: args.token,
                run_at: args.run_at.map(TimestampMillis::new),
            },
        )
        .map_err(ServiceError::Domain)?;
        if outcome != Outcome::Changed {
            return Ok(DirectAttempt::Applied(outcome));
        }
        let key: Key = key.clone();
        if let Some(log) = log {
            log.push_transition_raw(
                args.now,
                &key.0,
                &key.1,
                (args.from, args.to, args.fence),
                (args.token, args.run_at),
            );
        }
        let new_state_id = self.names.id(args.to).unwrap_or(u32::MAX);
        let new_sequence = if entered {
            let seq = self.next_sequence;
            self.next_sequence = self.next_sequence.saturating_add(1);
            entry.sequence = seq;
            seq
        } else {
            old_sequence
        };
        entry.state_id = new_state_id;
        let new_updated = entry.record.updated_at().get();
        let new_due = entry
            .record
            .next_run_at()
            .map_or(args.now, TimestampMillis::get);
        entry.history.push_record(
            &entry.record,
            entry.priority,
            entry.meta.as_deref(),
            (&key.0, &self.lists),
            self.tally.recording(history::default_cap()),
        );
        let (type_id, part_id, priority) = (entry.type_id, entry.part_id, entry.priority);
        self.note_arrival(type_id, new_state_id, part_id, priority);
        let mv = NonTerminalMove {
            slot_id,
            type_id,
            part_id,
            priority,
            old_state_id,
            new_state_id,
            old_due,
            new_due: Some(new_due),
            old_updated,
            new_updated,
            old_sequence,
            new_sequence,
        };
        self.move_nonterminal_indexes(&key, mv);
        Ok(DirectAttempt::Applied(Outcome::Changed))
    }

    /// Retries one running Flow directly in place under the default retry
    /// policy (or committed `run_at` on replay), logging a compact `RETRY`
    /// delta WAL record and emitting a coalesced arrival.
    pub(in super::super::super) fn apply_retry_direct(
        &mut self,
        args: RetryArgs<'_>,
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
            return Err(missing_retry_error(
                args.id,
                args.now,
                args.fence,
                args.explicit_run_at,
            ));
        };
        if !args.replay
            && !direct_eligible(entry, (self.retention_ms, false), &self.policies, |flags| {
                flags.blocks_direct_retry()
            })
        {
            return Ok(DirectAttempt::Fallback);
        }
        let old_state_id = entry.state_id;
        let old_updated = entry.record.updated_at().get();
        let old_due = Self::queue_due(entry);
        let has_new_error = args.error.is_some();
        let outcome = workflow::retry_in_place(
            &mut entry.record,
            DirectRetry {
                id: args.id,
                now: TimestampMillis::new(args.now),
                token: args.token,
                fence: Fence::new(args.fence),
                explicit_run_at: args.explicit_run_at.map(TimestampMillis::new),
                committed_run_at: args.committed_run_at.map(TimestampMillis::new),
                error: args.error,
            },
        )
        .map_err(ServiceError::Domain)?;
        let DirectRetryOutcome::Scheduled {
            run_at,
            run_state,
            replaced_error,
        } = outcome
        else {
            return Ok(match outcome {
                DirectRetryOutcome::LegacyNoop => DirectAttempt::Applied(Outcome::LegacyNoop),
                DirectRetryOutcome::Exhausted | DirectRetryOutcome::Scheduled { .. } => {
                    DirectAttempt::Fallback
                }
            });
        };
        let key: Key = key.clone();
        if let Some(log) = log {
            log.push_retry_raw(
                args.now,
                &key.0,
                &key.1,
                (args.token, args.fence, run_at.get()),
                entry.record.error().and_then(FlowValue::bytes),
            );
        }
        let retained_old =
            has_new_error && record_error_meta(entry, replaced_error, self.retention_ms);
        let new_state_id = self.names.id(&run_state).unwrap_or(u32::MAX);
        entry.state_id = new_state_id;
        let (type_id, part_id, priority) = (entry.type_id, entry.part_id, entry.priority);
        let new_updated = entry.record.updated_at().get();
        let sequence = entry.sequence;
        let recording = self.tally.recording(history::default_cap());
        let audit = (self.retention_ms, &*run_state, run_at);
        push_retry_history(entry, (&key.0, &self.lists), audit, recording);
        self.note_arrival(type_id, new_state_id, part_id, priority);
        let mv = NonTerminalMove {
            slot_id,
            type_id,
            part_id,
            priority,
            old_state_id,
            new_state_id,
            old_due,
            new_due: Some(run_at.get()),
            old_updated,
            new_updated,
            old_sequence: sequence,
            new_sequence: sequence,
        };
        self.move_nonterminal_indexes(&key, mv);
        if retained_old {
            self.kept_new(&key);
        }
        Ok(DirectAttempt::Applied(Outcome::Changed))
    }
}

fn direct_eligible(
    entry: &Entry,
    (retention_ms, moves): (u64, bool),
    policies: &Map<Vec<u8>, Arc<Installed>>,
    blocks: impl FnOnce(PolicyFlags) -> bool,
) -> bool {
    entry
        .meta
        .as_deref()
        .is_none_or(|meta| is_plain_meta(meta, retention_ms, moves))
        && !policies
            .get(entry.record.workflow_type())
            .is_some_and(|installed| blocks(installed.flags))
}

fn push_retry_history(
    entry: &mut Entry,
    place: (&Partition, &LastLists),
    (retention_ms, run_state, run_at): (u64, &[u8], TimestampMillis),
    recording: Recording<'_>,
) {
    let defaults = FlowMeta {
        retention_ttl_ms: retention_ms,
        ..FlowMeta::default()
    };
    let meta_ref = entry.meta.as_deref().unwrap_or(&defaults);
    let mut event = HistoryEvent::of(&entry.record, entry.priority, meta_ref, place);
    event.retry = Some(RetryHistory {
        decision: RetryDecision::Scheduled,
        run_state: run_state.to_vec(),
        next_run_at: Some(run_at),
        policy: RetryPolicy::default(),
    });
    entry.history.push(&event, recording);
}

fn missing_retry_error(
    id: &[u8],
    now: u64,
    fence: u64,
    explicit_run_at: Option<u64>,
) -> ServiceError {
    let base = missing_error(id, now, Some(fence));
    if matches!(base, ServiceError::Domain(DomainError::NotFound))
        && explicit_run_at.is_some_and(|at| at > MAX_EXACT_MILLIS)
    {
        return ServiceError::Domain(DomainError::RunAtTooLarge);
    }
    base
}
