//! Single-lookup in-place create on [`ShardState`] (ADR-015), plus shared
//! preflight helpers for in-place claim and complete submodules.

mod claim;
mod complete;
mod lifecycle;
#[cfg(test)]
mod policy_parity_tests;
mod raw_replay;
mod replay;
mod terminal;
mod transition;

pub(in super::super) use claim::ClaimSlotArgs;
pub(in super::super) use complete::CompleteArgs;
pub(in super::super) use lifecycle::{DirectAttempt, ExtendLeaseArgs, StepContinueArgs};
pub(in super::super) use terminal::{CancelArgs, FailArgs};
pub(in super::super) use transition::{NonTerminalMove, RetryArgs, TransitionArgs};

use wf_application::commands::flow::history;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::value::DomainError;
use wf_domain::workflow::{self, DirectCreate, FlowValue, MAX_EXACT_MILLIS, Outcome};
use wf_types::identity::RecordId;
use wf_types::version::TimestampMillis;

use super::super::super::command::RoundLog;
use super::super::catalog::catalog_insert_in;
use super::super::cold::names::is_terminal_id;
use super::super::events::History;
use super::super::index::{QueueCounters, queue_insert_in};
use super::super::{Entry, Key, KeyHash, ShardState, flow_key, flow_key_hashed, valid_id};

/// Inputs for [`ShardState::apply_create_direct`].
pub(in super::super) struct CreateArgs<'a> {
    pub(in super::super) now: u64,
    pub(in super::super) partition: Partition,
    pub(in super::super) id: Vec<u8>,
    pub(in super::super) flow_type: &'a [u8],
    pub(in super::super) state: &'a [u8],
    pub(in super::super) run_at: Option<u64>,
    pub(in super::super) payload: Option<Vec<u8>>,
    pub(in super::super) priority: u8,
}

/// Checks missing-record preflight errors in the exact order `reduce` does.
pub(super) fn missing_error(id: &[u8], now: u64, fence: Option<u64>) -> ServiceError {
    if id.starts_with(b"__ferricstore_schedule__:") {
        return ServiceError::Domain(DomainError::ReservedId);
    }
    if now > MAX_EXACT_MILLIS {
        return ServiceError::Domain(DomainError::NowTooLarge);
    }
    if fence.is_some_and(|f| f > MAX_EXACT_MILLIS) {
        return ServiceError::Domain(DomainError::FenceTooLarge);
    }
    ServiceError::Domain(DomainError::NotFound)
}

/// [`missing_error`] of a retry, which may say when to run.
pub(super) fn missing_retry_error(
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

impl ShardState {
    /// Creates one Flow directly inside `records`'s slab in a single
    /// hash-table lookup without boxing `Entry`, building a `CommittedCommand`,
    /// or discarding a `HistoryEntry`. When `log` is `Some`, appends the
    /// encoded WAL record straight into `log`'s flat slab.
    pub(in super::super) fn apply_create_direct(
        &mut self,
        args: CreateArgs<'_>,
        log: Option<&mut RoundLog>,
    ) -> Result<Outcome, ServiceError> {
        self.create_direct_keyed(args, log)
            .map(|_| Outcome::Changed)
    }

    /// [`Self::apply_create_direct`], returning the Key it stored the Flow
    /// under, so a caller that must name the Flow again (an all-or-nothing
    /// unit taking it back) does not build a second one.
    pub(in super::super) fn create_direct_keyed(
        &mut self,
        args: CreateArgs<'_>,
        log: Option<&mut RoundLog>,
    ) -> Result<Key, ServiceError> {
        self.create_direct_with(args, flow_key, log)
    }

    /// [`Self::create_direct_keyed`] for a caller that looked the Flow up and
    /// has the key's hash ([`ShardState::absent_key_hash`]): the stored key is
    /// built with it, so the bytes are hashed once.
    pub(in super::super) fn create_direct_hashed(
        &mut self,
        args: CreateArgs<'_>,
        hash: KeyHash,
        log: Option<&mut RoundLog>,
    ) -> Result<Key, ServiceError> {
        self.create_direct_with(
            args,
            |partition, id| flow_key_hashed(partition, id, hash),
            log,
        )
    }

    /// The create, storing the Flow under the key `key_of` builds from its
    /// partition and id (two instances, so neither pays for the other's way).
    fn create_direct_with(
        &mut self,
        args: CreateArgs<'_>,
        key_of: impl FnOnce(Partition, Vec<u8>) -> Key,
        log: Option<&mut RoundLog>,
    ) -> Result<Key, ServiceError> {
        valid_id(&args.id)?;
        let record_id = RecordId::new(args.id.clone()).map_err(|_| ServiceError::InvalidId)?;
        let record = workflow::create_direct(
            None,
            DirectCreate {
                id: record_id,
                now: TimestampMillis::new(args.now),
                workflow_type: args.flow_type,
                state: args.state,
                run_at: args.run_at.map(TimestampMillis::new),
                payload: args.payload,
            },
        )
        .map_err(ServiceError::Domain)?;
        let key = key_of(args.partition, args.id);
        if self.records.has_stub_key(&key) {
            self.warm(&key)?;
            return Err(ServiceError::Domain(DomainError::AlreadyExists));
        }
        let type_id = self.names.id(record.workflow_type()).unwrap_or(u32::MAX);
        let state_id = self.names.id(record.state()).unwrap_or(u32::MAX);
        let part_id = self.partitions.id(&key.0);
        let sequence = self.sequence();
        let updated = record.updated_at().get();
        let is_term = is_terminal_id(state_id);
        let removal = is_term.then(|| (updated.saturating_add(self.retention_ms), sequence));
        let needs_lane = !is_term && self.has_fifo_policy;
        let needs_place = record.payload().is_some_and(|v| v.len() > 64 * 1024);
        let Some(slot_id) = self.records.try_insert_hot_with(key.clone(), || Entry {
            record,
            priority: args.priority,
            type_id,
            state_id,
            part_id,
            sequence,
            meta: None,
            history: History::default(),
        }) else {
            return Err(ServiceError::Domain(DomainError::AlreadyExists));
        };
        let queue_slot = if let Some(stored) = self.records.slot_mut(slot_id) {
            stored.history.push_record(
                &stored.record,
                stored.priority,
                None,
                (&key.0, &self.lists),
                self.tally.recording(history::default_cap()),
            );
            if let Some(log) = log {
                log.push_create_raw(
                    args.now,
                    &key.0,
                    &key.1,
                    (args.flow_type, args.state, args.run_at, args.priority),
                    stored.record.payload().and_then(FlowValue::bytes),
                );
            }
            Self::queue_slot(stored)
        } else {
            None
        };
        catalog_insert_in(
            &mut self.catalog,
            (type_id, state_id, part_id),
            &key,
            (updated, sequence),
        );
        if let Some((queue, slot)) = queue_slot {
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
                queue,
                part_id,
                slot,
                slot_id,
            );
        }
        if let Some(slot) = removal {
            self.removals.insert(slot, key.clone());
        }
        if is_term {
            self.cold.demote.push_back(key.clone());
        }
        if needs_place || needs_lane {
            self.finish_create_rare(&key, needs_place, needs_lane);
        }
        Ok(key)
    }

    fn finish_create_rare(&mut self, key: &Key, needs_place: bool, needs_lane: bool) {
        if needs_lane {
            let lane_info = self.records.hot_mut_key(key).map(|entry| {
                let record = &entry.record;
                (
                    record.workflow_type().to_vec(),
                    super::super::fifo::logical_state(record).to_vec(),
                    u8::from(record.state() != super::super::RUNNING),
                    entry.sequence,
                )
            });
            if let Some((flow_type, logical, running, seq)) = lane_info
                && self.laned(&flow_type)
            {
                self.lanes
                    .entry((flow_type, logical))
                    .or_default()
                    .entry(key.0.clone())
                    .or_default()
                    .insert((running, seq, key.clone()));
            }
        }
        if needs_place {
            let stays = self.records.hot_mut_key(key).is_some_and(|entry| {
                !is_terminal_id(entry.state_id)
                    && entry.record.workflow_type()
                        != wf_application::commands::flow::schedule::SCHEDULE_TYPE.as_bytes()
            });
            if stays {
                self.cold.placing.note(key);
            }
        }
    }
}
