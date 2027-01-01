//! The queue fast path's create and complete on one shard (ADR-011): a
//! logical record each, decided in place and encoded directly into the
//! round's flat WAL buffer without intermediate `Logged` or per-item
//! allocations.

use wf_application::commands::flow::create::CreateFlow;
use wf_application::commands::flow::value_codec;
use wf_application::commands::queue::{
    CompleteFlow, ItemOutcome, NewFlow, PackedCompleteItem, PackedCreateItem, Partition,
    ServiceError,
};
use wf_domain::value::DomainError;
use wf_domain::workflow::Outcome;

use super::super::command::RoundLog;
use super::store::{CompleteArgs, CreateArgs};
use super::{ShardState, flow_key, valid_id};

impl ShardState {
    fn create_checked(
        &mut self,
        now: u64,
        shape: (&[u8], &[u8], Option<u64>, u8),
        (id, payload): (Vec<u8>, Option<Vec<u8>>),
        partition: Partition,
        log: &mut RoundLog,
    ) -> ItemOutcome {
        let (flow_type, state, run_at, priority) = shape;
        let explicit = matches!(partition, Partition::Named(_));
        self.fifo_guard((flow_type, state), false, priority, Some(explicit))?;
        if self.limits_new(flow_type, state) {
            return self.create_limited(now, shape, (id, payload), partition, log);
        }
        let applied = self.apply_create_direct(
            CreateArgs {
                now,
                partition,
                id,
                flow_type,
                state,
                run_at,
                payload,
                priority,
            },
            Some(log),
        );
        match applied {
            Ok(Outcome::Changed | _) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// The same for a type whose policy limits its Flows: they carry their
    /// limits from the start, which the compact record has no room for.
    fn create_limited(
        &mut self,
        now: u64,
        (flow_type, state, run_at_ms, priority): (&[u8], &[u8], Option<u64>, u8),
        (id, payload): (Vec<u8>, Option<Vec<u8>>),
        partition: Partition,
        log: &mut RoundLog,
    ) -> ItemOutcome {
        valid_id(&id)?;
        let key = flow_key(partition.clone(), id.clone());
        self.warm(&key)?;
        if self.records.contains_key(&key) {
            return Err(ServiceError::Domain(DomainError::AlreadyExists));
        }
        let create = CreateFlow {
            run_at_ms,
            priority,
            payload,
            partition_key: match &partition {
                Partition::Named(name) => Some(name.clone()),
                Partition::Auto(_) => None,
            },
            ..CreateFlow::plain(id, flow_type.to_vec(), state.to_vec())
        };
        let (outcome, change) = self.create_flow(now, create, partition);
        log.extend(change);
        outcome.map(drop)
    }

    /// Creates one Flow from an owned [`NewFlow`] and appends its WAL record
    /// into `log`.
    pub(crate) fn create_into(
        &mut self,
        now: u64,
        shape: (&[u8], &[u8], Option<u64>, u8),
        flow: NewFlow,
        partition: Partition,
        log: &mut RoundLog,
    ) -> ItemOutcome {
        self.create_checked(
            now,
            shape,
            (flow.id, flow.payload.map(value_codec::escape)),
            partition,
            log,
        )
    }

    /// Creates one Flow directly from a packed batch slab, allocating owned
    /// `id`/`payload` bytes on the shard thread so no cross-thread frees occur.
    pub(crate) fn create_packed_into(
        &mut self,
        now: u64,
        data: &[u8],
        shape: (&[u8], &[u8], Option<u64>, u8),
        item: &PackedCreateItem,
        partition: Partition,
        log: &mut RoundLog,
    ) -> ItemOutcome {
        let id = item.id.slice(data).to_vec();
        let payload = item
            .payload
            .map(|span| value_codec::escape(span.slice(data).to_vec()));
        self.create_checked(now, shape, (id, payload), partition, log)
    }

    fn complete_checked(
        &mut self,
        now: u64,
        partition: &Partition,
        (id, token, fence, result): (&[u8], &[u8], u64, Option<Vec<u8>>),
        log: &mut RoundLog,
    ) -> ItemOutcome {
        // Past its active-time limit, the Flow fails for it (audit gap G21).
        if self.any_overdue(now) {
            let key = super::flow_key(partition.clone(), id.to_vec());
            if self.overdue(&key, now) {
                let exceeded = ServiceError::rejected("ERR flow max_active_ms exceeded".to_owned());
                log.extend(self.time_out_one(now, now, &key));
                return Err(exceeded);
            }
        }
        let applied = self.apply_complete_direct(
            CompleteArgs {
                now,
                partition,
                id,
                token,
                fence,
                result,
            },
            Some(log),
        );
        match applied {
            Ok(Outcome::Changed | _) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Completes one claimed Flow from an owned [`CompleteFlow`].
    pub(crate) fn complete_into(
        &mut self,
        now: u64,
        completion: CompleteFlow,
        partition: &Partition,
        log: &mut RoundLog,
    ) -> ItemOutcome {
        self.complete_checked(
            now,
            partition,
            (
                &completion.id,
                &completion.lease_token,
                completion.fence,
                completion.result.map(value_codec::escape),
            ),
            log,
        )
    }

    /// Completes one claimed Flow directly from a packed batch slab, borrowing
    /// `id` and `lease_token` with zero per-item allocations.
    pub(crate) fn complete_packed_into(
        &mut self,
        now: u64,
        data: &[u8],
        item: &PackedCompleteItem,
        partition: &Partition,
        log: &mut RoundLog,
    ) -> ItemOutcome {
        let result = item
            .result
            .map(|span| value_codec::escape(span.slice(data).to_vec()));
        self.complete_checked(
            now,
            partition,
            (
                item.id.slice(data),
                item.lease_token.slice(data),
                item.fence,
                result,
            ),
            log,
        )
    }
}

#[cfg(test)]
mod tests;
