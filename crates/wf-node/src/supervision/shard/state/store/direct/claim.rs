//! Single-lookup in-place claim and reclaim inside `records.hot`.

use wf_application::commands::flow::history;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::value::{DomainError, InputField};
use wf_domain::workflow::{self, DirectClaim, Outcome};
use wf_types::identity::RecordId;
use wf_types::version::TimestampMillis;

use super::super::super::catalog::{catalog_insert_in, catalog_remove_in};
use super::super::super::cold::names::STATE_RUNNING;
use super::super::super::index::{queue_insert_in, queue_remove_in};
use super::super::super::{Key, QueueKey, ShardState, flow_key, valid_id};
use super::{capture_old, missing_error};

/// Arguments for [`ShardState::apply_claim_direct`] and
/// [`ShardState::apply_claim_direct_with`].
#[derive(Clone, Copy)]
pub(in super::super::super) struct ClaimArgs<'a> {
    pub(in super::super::super) key: Option<&'a Key>,
    pub(in super::super::super) now: u64,
    pub(in super::super::super) partition: &'a Partition,
    pub(in super::super::super) id: &'a [u8],
    pub(in super::super::super) expected_state: &'a [u8],
    pub(in super::super::super) worker: &'a [u8],
    pub(in super::super::super) token: &'a [u8],
    pub(in super::super::super) lease_ms: u64,
    pub(in super::super::super) reclaim: bool,
}

/// Outcome of [`ShardState::apply_claim_direct`], carrying the claimed
/// record's fence and run state so callers skip a second table lookup.
pub(in super::super::super) enum ClaimApplied {
    Changed { fence: u64, run_state: Vec<u8> },
    NotEligible,
}

impl ShardState {
    /// Claims or reclaims one Flow directly in place inside `records.hot`
    /// with a single hash lookup and zero `take_entry` / `insert` churn,
    /// passing `(new_fence, run_state)` to `on_changed` without allocating.
    pub(in super::super::super) fn apply_claim_direct_with<R>(
        &mut self,
        args: ClaimArgs<'_>,
        on_changed: impl FnOnce(u64, &[u8]) -> R,
    ) -> Result<Option<R>, ServiceError> {
        if args.token.is_empty() {
            return Err(ServiceError::Domain(DomainError::EmptyValue(
                InputField::LeaseToken,
            )));
        }
        valid_id(args.id)?;
        if !self.lanes.is_empty() {
            return self.apply_claim_via_decide(args, on_changed);
        }
        let entry = match args.key {
            Some(key) => self.records.hot_mut_key(key),
            None => self.records.hot_mut_ref(args.partition, args.id),
        };
        let Some(entry) = entry else {
            return self.claim_cold_or_missing(args, on_changed);
        };
        let old = capture_old(entry, self.retention_ms);
        let outcome = workflow::claim_in_place(
            &mut entry.record,
            DirectClaim {
                id: args.id,
                now: TimestampMillis::new(args.now),
                expected_state: args.expected_state,
                worker: args.worker,
                token: args.token,
                lease_ms: args.lease_ms,
                reclaim: args.reclaim,
            },
        )
        .map_err(ServiceError::Domain)?;
        if outcome != Outcome::Changed {
            return Ok(None);
        }
        let key = &entry.key;
        if let Some((queue, slot)) = old.queue {
            queue_remove_in(
                &mut self.queues,
                &mut (
                    &mut self.ready,
                    &mut self.ready_by_priority,
                    &mut self.leased,
                ),
                queue,
                slot,
                key,
            );
        }
        catalog_remove_in(
            &mut self.catalog,
            (old.type_id, old.state_id, old.part_id),
            (old.updated, old.sequence),
        );
        entry.state_id = STATE_RUNNING;
        let cap = entry
            .meta
            .as_deref()
            .map_or_else(history::default_cap, |meta| meta.history_max_events);
        entry.history.push_record(
            &entry.record,
            entry.priority,
            entry.meta.as_deref(),
            &key.0,
            cap,
        );
        if let Some(deadline) = entry.record.lease().map(|lease| lease.deadline.get()) {
            let new_queue = QueueKey {
                type_id: entry.type_id,
                state_id: STATE_RUNNING,
                priority: entry.priority,
            };
            queue_insert_in(
                &mut self.queues,
                &mut (
                    &mut self.ready,
                    &mut self.ready_by_priority,
                    &mut self.leased,
                ),
                new_queue,
                (deadline, entry.sequence),
                key,
            );
        }
        catalog_insert_in(
            &mut self.catalog,
            (entry.type_id, STATE_RUNNING, entry.part_id),
            key,
            (args.now, entry.sequence),
        );
        Ok(Some(on_changed(
            entry.record.fence().get(),
            entry.record.run_state().unwrap_or_default(),
        )))
    }

    /// Claims or reclaims one Flow in place, materializing [`ClaimApplied`].
    pub(in super::super::super) fn apply_claim_direct(
        &mut self,
        args: ClaimArgs<'_>,
    ) -> Result<ClaimApplied, ServiceError> {
        match self.apply_claim_direct_with(args, |fence, run_state| (fence, run_state.to_vec()))? {
            Some((fence, run_state)) => Ok(ClaimApplied::Changed { fence, run_state }),
            None => Ok(ClaimApplied::NotEligible),
        }
    }

    fn claim_cold_or_missing<R>(
        &mut self,
        args: ClaimArgs<'_>,
        on_changed: impl FnOnce(u64, &[u8]) -> R,
    ) -> Result<Option<R>, ServiceError> {
        let has_stub = match args.key {
            Some(key) => self.records.has_stub_key(key),
            None => self.records.has_stub_ref(args.partition, args.id),
        };
        if has_stub {
            return self.apply_claim_via_decide(args, on_changed);
        }
        Err(missing_error(args.id, args.now, None))
    }

    fn apply_claim_via_decide<R>(
        &mut self,
        args: ClaimArgs<'_>,
        on_changed: impl FnOnce(u64, &[u8]) -> R,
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
        let Some(entry) = self.hot(&key) else {
            return Ok(None);
        };
        Ok(Some(on_changed(
            entry.record.fence().get(),
            entry.record.run_state().unwrap_or_default(),
        )))
    }
}
