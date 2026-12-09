//! Single-lookup in-place create on [`ShardState`] (ADR-015), plus shared
//! snapshot helpers for in-place claim and complete submodules.

mod claim;
mod complete;

pub(in super::super) use claim::{ClaimApplied, ClaimArgs};
pub(in super::super) use complete::CompleteArgs;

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
use super::super::index::queue_insert_in;
use super::super::retention::removal_slot_of;
use super::super::{Entry, Key, QueueKey, ShardState, flow_key, valid_id};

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

/// Snapshot of an entry's indexed coordinates before an in-place mutation.
pub(super) struct OldIndex {
    pub(super) queue: Option<(QueueKey, (u64, u64))>,
    pub(super) type_id: u32,
    pub(super) state_id: u32,
    pub(super) part_id: u32,
    pub(super) updated: u64,
    pub(super) sequence: u64,
    pub(super) deadline: Option<(u64, u64)>,
    pub(super) removal: Option<(u64, u64)>,
}

pub(super) fn capture_old(entry: &Entry, retention_ms: u64) -> OldIndex {
    OldIndex {
        queue: ShardState::queue_slot(entry),
        type_id: entry.type_id,
        state_id: entry.state_id,
        part_id: entry.part_id,
        updated: entry.record.updated_at().get(),
        sequence: entry.sequence,
        deadline: ShardState::deadline_slot(entry),
        removal: if is_terminal_id(entry.state_id) {
            removal_slot_of(retention_ms, entry)
        } else {
            None
        },
    }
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

impl ShardState {
    /// Creates one Flow directly in `records.hot` in a single hash-table
    /// lookup without building a `CommittedCommand` or discarding a
    /// `HistoryEntry`. When `log` is `Some`, appends the encoded WAL record
    /// straight into `log`'s flat slab.
    pub(in super::super) fn apply_create_direct(
        &mut self,
        args: CreateArgs<'_>,
        log: Option<&mut RoundLog>,
    ) -> Result<Outcome, ServiceError> {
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
        let key = flow_key(args.partition, args.id);
        if self.records.has_stub_key(&key) {
            self.warm(&key)?;
            return Err(ServiceError::Domain(DomainError::AlreadyExists));
        }
        let type_id = self.names.id(record.workflow_type()).unwrap_or(u32::MAX);
        let state_id = self.names.id(record.state()).unwrap_or(u32::MAX);
        let part_id = self.partitions.id(&key.0);
        let sequence = self.sequence();
        let mut entry = Box::new(Entry {
            key: key.clone(),
            record,
            priority: args.priority,
            type_id,
            state_id,
            part_id,
            sequence,
            meta: None,
            history: History::default(),
        });
        entry.history.push_record(
            &entry.record,
            entry.priority,
            None,
            &key.0,
            history::default_cap(),
        );
        let Ok(stored) = self.records.try_insert_hot(key.clone(), entry) else {
            return Err(ServiceError::Domain(DomainError::AlreadyExists));
        };
        if let Some(log) = log {
            log.push_create_raw(
                args.now,
                &key.0,
                &key.1,
                (args.flow_type, args.state, args.run_at, args.priority),
                stored.record.payload().and_then(FlowValue::bytes),
            );
        }
        let queue_slot = Self::queue_slot(stored);
        let updated = stored.record.updated_at().get();
        let removal = removal_slot_of(self.retention_ms, stored);
        let is_term = is_terminal_id(state_id);
        let needs_lane = !is_term && !self.policies.is_empty();
        let needs_place = stored.record.payload().is_some_and(|v| v.len() > 64 * 1024);
        catalog_insert_in(
            &mut self.catalog,
            (type_id, state_id, part_id),
            &key,
            (updated, sequence),
        );
        if let Some((queue, slot)) = queue_slot {
            queue_insert_in(
                &mut self.queues,
                &mut (
                    &mut self.ready,
                    &mut self.ready_by_priority,
                    &mut self.leased,
                ),
                queue,
                slot,
                &key,
            );
        }
        if let Some(slot) = removal {
            self.expiries.insert(slot, key.clone());
        }
        if is_term {
            self.cold.demote.push(key.clone());
        }
        if needs_place || needs_lane {
            self.finish_create_rare(&key, needs_place, needs_lane);
        }
        Ok(Outcome::Changed)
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
