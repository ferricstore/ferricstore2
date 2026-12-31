//! Start-and-claim and deterministic step chains on the owning shard
//! (ADR-014 step 6, Wave 10B, Wave 11F).
//!
//! A step chain runs every version of one Flow in place through the direct
//! domain reducers (`start_and_claim_direct`, `step_continue_in_place`,
//! `complete_in_place`) and stores the result as one change whose after-image
//! carries all of its events. Each continuation keeps the first lease deadline,
//! as Elixir's chain does.

mod start_claim;

pub(super) use start_claim::StartAndClaimArgs;

use wf_application::commands::flow::history::HistoryEvent;
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::flow::start::RunSteps;
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::workflow::{
    self, DirectComplete, DirectStartAndClaim, DirectStepContinue, WorkflowRecord,
};
use wf_types::identity::RecordId;
use wf_types::version::TimestampMillis;

use super::super::command::Logged;
use super::catalog::catalog_insert_in;
use super::cold::names::STATE_COMPLETED;
use super::events::History;
use super::{Entry, Key, ShardState, flow_key};

impl ShardState {
    /// `FLOW.RUN_STEPS_MANY` for the items this shard owns, all or
    /// nothing as in Elixir's single state-machine command: when one item
    /// fails, every item here gets that error and none is stored.
    pub(crate) fn run_steps(
        &mut self,
        wall: u64,
        spec: &RunSteps,
        items: Vec<(usize, Vec<u8>, Partition)>,
    ) -> (super::BatchReplies, Vec<Logged>) {
        let mut logged = Vec::with_capacity(items.len());
        let mut done: Vec<Key> = Vec::with_capacity(items.len());
        let mut token_buf = Vec::with_capacity(64);
        let mut failure = None;
        for (_, id, partition) in &items {
            match self.run_chain(wall, spec, id.clone(), partition.clone(), &mut token_buf) {
                Ok(change) => {
                    logged.push(change);
                    done.push(flow_key(partition.clone(), id.clone()));
                }
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        if let Some(error) = failure {
            for key in done {
                self.take_entry(&key);
            }
            let failed = items
                .into_iter()
                .map(|(position, _, _)| (position, Err(error.clone())))
                .collect();
            return (failed, Vec::new());
        }
        let outcomes = items
            .into_iter()
            .map(|(position, _, _)| (position, Ok(Term::text("OK"))))
            .collect();
        (outcomes, logged)
    }

    fn run_chain(
        &mut self,
        wall: u64,
        spec: &RunSteps,
        id: Vec<u8>,
        partition: Partition,
        token_buf: &mut Vec<u8>,
    ) -> Result<Logged, ServiceError> {
        self.may_lease()?;
        let now = spec.now_ms.unwrap_or(wall);
        let key: Key = flow_key(partition, id);
        if self.records.contains_key(&key) {
            return Err(ServiceError::rejected("ERR flow already exists".to_owned()));
        }
        let first = spec.states.first().ok_or(ServiceError::Unavailable)?;
        let mut meta = FlowMeta {
            retention_ttl_ms: spec.retention_ttl_ms.unwrap_or(self.retention_ms),
            ..self.defaults()
        };
        let record_id = RecordId::new(key.1.to_vec()).map_err(|_| ServiceError::InvalidId)?;
        let mut record = workflow::start_and_claim_direct(DirectStartAndClaim {
            id: record_id,
            now: TimestampMillis::new(now),
            workflow_type: &spec.flow_type,
            state: first,
            worker: &spec.worker,
            lease_ms: spec.lease_ms,
            payload: spec.payload.clone(),
        })
        .map_err(ServiceError::Domain)?;
        let mut events = Vec::with_capacity(spec.states.len().saturating_add(1));
        events.push(HistoryEvent::of(&record, 0, &meta, (&key.0, &self.lists)));
        let mut at = now;
        for pair in spec.states.windows(2) {
            let [from, to] = pair else { continue };
            at = at.saturating_add(1);
            let lease = record.lease().ok_or(ServiceError::Unavailable)?;
            let deadline = lease.deadline.get();
            token_buf.clear();
            token_buf.extend_from_slice(lease.token.as_bytes());
            let fence = record.fence();
            workflow::step_continue_in_place(
                &mut record,
                DirectStepContinue {
                    id: &key.1,
                    now: TimestampMillis::new(at),
                    token: token_buf,
                    fence,
                    from,
                    to,
                    worker: None,
                    lease_ms: deadline.saturating_sub(at).max(1),
                },
            )
            .map_err(ServiceError::Domain)?;
            events.push(HistoryEvent::of(&record, 0, &meta, (&key.0, &self.lists)));
        }
        at = at.saturating_add(1);
        let lease = record.lease().ok_or(ServiceError::Unavailable)?;
        token_buf.clear();
        token_buf.extend_from_slice(lease.token.as_bytes());
        let fence = record.fence();
        workflow::complete_in_place(
            &mut record,
            DirectComplete {
                id: &key.1,
                now: TimestampMillis::new(at),
                token: token_buf,
                fence,
                result: spec.result.clone(),
            },
        )
        .map_err(ServiceError::Domain)?;
        if spec.result.is_some() {
            meta.result_version = record.version();
        }
        let removal_at = at.max(wall).saturating_add(meta.retention_ttl_ms);
        meta.terminal_until = Some(removal_at);
        events.push(HistoryEvent::of(&record, 0, &meta, (&key.0, &self.lists)));
        self.fits(&key, (&record, 0, Some(&meta)), &events)?;
        let plain_terminal = !self.policies.contains_key(&spec.flow_type)
            && spec.payload.as_ref().is_none_or(|p| p.len() <= 64 * 1024)
            && spec.result.as_ref().is_none_or(|r| r.len() <= 64 * 1024);
        if plain_terminal {
            self.insert_completed_chain(&key, record, meta, &events, removal_at)?;
        } else {
            let _new = self.put_events(key.clone(), (record, 0, Some(Box::new(meta))), &events);
        }
        self.after_image_with_events(&key, &events, None)
    }

    fn insert_completed_chain(
        &mut self,
        key: &Key,
        record: WorkflowRecord,
        meta: FlowMeta,
        events: &[HistoryEvent],
        removal_at: u64,
    ) -> Result<(), ServiceError> {
        let type_id = self.names.id(record.workflow_type()).unwrap_or(u32::MAX);
        let part_id = self.partitions.id(&key.0);
        let sequence = self.sequence();
        let updated = record.updated_at().get();
        let cap = meta.history_max_events;
        let Some(slot_id) = self.records.try_insert_hot_with(key.clone(), || Entry {
            record,
            priority: 0,
            type_id,
            state_id: STATE_COMPLETED,
            part_id,
            sequence,
            meta: Some(Box::new(meta)),
            history: History::default(),
        }) else {
            return Err(ServiceError::rejected("ERR flow already exists".to_owned()));
        };
        if let Some(stored) = self.records.slot_mut(slot_id) {
            for event in events {
                stored.history.push(event, self.tally.recording(cap));
            }
        }
        catalog_insert_in(
            &mut self.catalog,
            (type_id, STATE_COMPLETED, part_id),
            key,
            (updated, sequence),
        );
        self.removals.insert((removal_at, sequence), key.clone());
        self.cold.demote.push_back(key.clone());
        Ok(())
    }
}
