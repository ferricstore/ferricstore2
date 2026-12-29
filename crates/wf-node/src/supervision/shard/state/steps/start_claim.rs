//! Direct `FLOW.START_AND_CLAIM` execution and compact WAL tag `28` replay
//! (ADR-014 step 6, Wave 11F).

use wf_application::commands::flow::FlowCommand;
use wf_application::commands::flow::create::CreateFlow;
use wf_application::commands::flow::history;
use wf_application::commands::flow::record::Include;
use wf_application::commands::flow::start::StartAndClaim;
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::value::DomainError;
use wf_domain::workflow::{self, DirectStartAndClaim, FlowValue, Outcome, WorkflowRecord};
use wf_types::identity::RecordId;
use wf_types::version::TimestampMillis;

use super::super::super::command::{DeltaLogged, Logged, RoundLog};
use super::super::catalog::catalog_insert_in;
use super::super::cold::names::STATE_RUNNING;
use super::super::events::History;
use super::super::flow::Executed;
use super::super::index::{QueueCounters, queue_insert_in};
use super::super::{Entry, Key, ShardState, flow_key, flow_key_hashed};

/// Inputs for [`ShardState::apply_start_and_claim_direct`].
pub(in super::super) struct StartAndClaimArgs<'a> {
    pub(in super::super) now: u64,
    pub(in super::super) partition: Partition,
    pub(in super::super) id: Vec<u8>,
    pub(in super::super) flow_type: &'a [u8],
    pub(in super::super) state: &'a [u8],
    pub(in super::super) worker: &'a [u8],
    pub(in super::super) lease_ms: u64,
    pub(in super::super) payload: Option<Vec<u8>>,
    pub(in super::super) priority: u8,
}

#[derive(Clone, Copy)]
struct StartDirectFields<'a> {
    now: u64,
    flow_type: &'a [u8],
    state: &'a [u8],
    worker: &'a [u8],
    lease_ms: u64,
    priority: u8,
}

/// Elixir's start-and-claim reply: the record map, which always names
/// `max_active_ms` and `value_refs`.
fn start_reply(record: Term) -> Term {
    let Term::Map(mut entries) = record else {
        return record;
    };
    for key in [&b"max_active_ms"[..], b"value_refs"] {
        if !entries.iter().any(|(name, _)| name.as_slice() == key) {
            let value = if key == b"value_refs" {
                Term::Map(Vec::new())
            } else {
                Term::Nil
            };
            entries.push((key.to_vec(), value));
        }
    }
    Term::Map(entries)
}

fn is_plain_start(create: &CreateFlow) -> bool {
    create.parent_flow_id.is_none()
        && create.root_flow_id.is_none()
        && create.correlation_id.is_none()
        && create.retention_ttl_ms.is_none()
        && create.max_active_ms.is_none()
        && create.history_hot_max_events.is_none()
        && create.history_max_events.is_none()
        && create.attributes.is_empty()
        && create.state_meta.is_empty()
        && create.values.is_empty()
        && create.value_refs.is_empty()
        && create.payload_ref.is_none()
        && create.payload.as_ref().is_none_or(|p| p.len() <= 64 * 1024)
}

impl ShardState {
    /// Plain default `FLOW.START_AND_CLAIM` takes the single-lookup slab path
    /// and writes compact raw WAL tag `28` directly into `log`; policied,
    /// large-payload, metadata-bearing, or colliding starts fall back to
    /// `execute`.
    pub(in super::super) fn start_and_claim_into(
        &mut self,
        wall: u64,
        start: StartAndClaim,
        partition: Partition,
        log: &mut RoundLog,
    ) -> Result<Term, ServiceError> {
        self.may_lease()?;
        if is_plain_start(&start.create)
            && !self.policies.contains_key(&start.create.flow_type)
            && let Some(hash) = self.absent_key_hash(&partition, &start.create.id)
        {
            let now = start.create.now_ms.unwrap_or(wall);
            let key = flow_key_hashed(partition, start.create.id, hash);
            let fields = StartDirectFields {
                now,
                flow_type: &start.create.flow_type,
                state: &start.create.state,
                worker: &start.worker,
                lease_ms: start.lease_ms,
                priority: start.create.priority,
            };
            self.start_plain_direct(&key, fields, start.create.payload, Some(log))?;
            let reply = self
                .record_term(&key, &Include::default())
                .map_or(Term::Nil, start_reply);
            return Ok(reply);
        }
        let (result, change) =
            self.execute(wall, FlowCommand::StartAndClaim(Box::new(start)), partition);
        log.extend(change);
        result
    }

    /// Replays one compact `START_AND_CLAIM` (WAL tag `28`) directly into the
    /// hot slab without building a `Logged::Put` after-image.
    pub(in super::super) fn apply_start_and_claim_direct(
        &mut self,
        args: StartAndClaimArgs<'_>,
    ) -> Result<Outcome, ServiceError> {
        let key = flow_key(args.partition, args.id);
        if self.records.has_stub_key(&key) {
            self.warm(&key)?;
            return Err(ServiceError::Domain(DomainError::AlreadyExists));
        }
        let fields = StartDirectFields {
            now: args.now,
            flow_type: args.flow_type,
            state: args.state,
            worker: args.worker,
            lease_ms: args.lease_ms,
            priority: args.priority,
        };
        self.start_plain_direct(&key, fields, args.payload, None)?;
        Ok(Outcome::Changed)
    }

    /// `FLOW.START_AND_CLAIM` on the shard owning the new Flow.
    pub(crate) fn start_and_claim(
        &mut self,
        wall: u64,
        start: StartAndClaim,
        partition: Partition,
    ) -> Executed {
        match self.try_start(wall, start, partition) {
            Ok((reply, logged)) => (Ok(reply), Some(logged)),
            Err(error) => (Err(error), None),
        }
    }

    fn try_start(
        &mut self,
        wall: u64,
        start: StartAndClaim,
        partition: Partition,
    ) -> Result<(Term, Logged), ServiceError> {
        self.may_lease()?;
        let StartAndClaim {
            create,
            worker,
            lease_ms,
        } = start;
        let now = create.now_ms.unwrap_or(wall);
        let key: Key = flow_key(partition, create.id.clone());
        if self.records.contains_key(&key) {
            return Err(ServiceError::rejected("ERR flow already exists".to_owned()));
        }
        // A start enters its state running, which a FIFO state refuses as
        // Elixir's `flow_require_fifo_entry/4` does (audit gap G76).
        self.fifo_guard(
            (&create.flow_type, &create.state),
            true,
            create.priority,
            None,
        )?;
        let plain = is_plain_start(&create) && !self.policies.contains_key(&create.flow_type);
        let meta = if plain {
            None
        } else {
            Some(Box::new(self.new_meta(&create)?))
        };
        let priority = create.priority;
        let record_id = RecordId::new(create.id).map_err(|_| ServiceError::InvalidId)?;
        let record = workflow::start_and_claim_direct(DirectStartAndClaim {
            id: record_id,
            now: TimestampMillis::new(now),
            workflow_type: &create.flow_type,
            state: &create.state,
            worker: &worker,
            lease_ms,
            payload: create.payload,
        })
        .map_err(ServiceError::Domain)?;

        let logged = if plain {
            let fields = StartDirectFields {
                now,
                flow_type: &create.flow_type,
                state: &create.state,
                worker: &worker,
                lease_ms,
                priority,
            };
            self.insert_plain_started(&key, record, fields, None)?;
            let payload = self
                .hot(&key)
                .and_then(|entry| entry.record.payload())
                .and_then(FlowValue::bytes)
                .map(<[u8]>::to_vec);
            Logged::Delta(DeltaLogged::StartAndClaim {
                now,
                partition: key.0.clone(),
                id: key.1.to_vec(),
                flow_type: create.flow_type,
                state: create.state,
                worker,
                lease_ms,
                payload,
                priority,
            })
        } else {
            self.fits(&key, (&record, priority, meta.as_deref()), &[])?;
            let _new = self.put(key.clone(), (record, priority, meta), None);
            self.after_image(&key, None)?
        };
        let reply = self
            .record_term(&key, &Include::default())
            .map_or(Term::Nil, start_reply);
        Ok((reply, logged))
    }

    fn start_plain_direct(
        &mut self,
        key: &Key,
        fields: StartDirectFields<'_>,
        payload: Option<Vec<u8>>,
        log: Option<&mut RoundLog>,
    ) -> Result<(), ServiceError> {
        let record_id = RecordId::new(key.1.to_vec()).map_err(|_| ServiceError::InvalidId)?;
        let record = workflow::start_and_claim_direct(DirectStartAndClaim {
            id: record_id,
            now: TimestampMillis::new(fields.now),
            workflow_type: fields.flow_type,
            state: fields.state,
            worker: fields.worker,
            lease_ms: fields.lease_ms,
            payload,
        })
        .map_err(ServiceError::Domain)?;
        self.insert_plain_started(key, record, fields, log)
    }

    fn insert_plain_started(
        &mut self,
        key: &Key,
        record: WorkflowRecord,
        fields: StartDirectFields<'_>,
        log: Option<&mut RoundLog>,
    ) -> Result<(), ServiceError> {
        let type_id = self.names.id(record.workflow_type()).unwrap_or(u32::MAX);
        let part_id = self.partitions.id(&key.0);
        let sequence = self.sequence();
        let updated = record.updated_at().get();
        let Some(slot_id) = self.records.try_insert_hot_with(key.clone(), || Entry {
            record,
            priority: fields.priority,
            type_id,
            state_id: STATE_RUNNING,
            part_id,
            sequence,
            meta: None,
            history: History::default(),
        }) else {
            return Err(ServiceError::Domain(DomainError::AlreadyExists));
        };
        let queue_slot = self.records.slot_mut(slot_id).and_then(|stored| {
            stored.history.push_record(
                &stored.record,
                stored.priority,
                None,
                (&key.0, &self.lists),
                self.tally.recording(history::default_cap()),
            );
            if let Some(log) = log {
                log.push_start_and_claim_raw(
                    fields.now,
                    &key.0,
                    &key.1,
                    (fields.flow_type, fields.state, fields.worker),
                    (fields.lease_ms, fields.priority),
                    stored.record.payload().and_then(FlowValue::bytes),
                );
            }
            Self::queue_slot(stored)
        });
        catalog_insert_in(
            &mut self.catalog,
            (type_id, STATE_RUNNING, part_id),
            key,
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
        Ok(())
    }
}
