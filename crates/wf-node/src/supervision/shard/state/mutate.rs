//! Single-Flow lifecycle mutations on the owning shard (ADR-014 step 3).
//!
//! The domain reducer decides the lifecycle record; this module applies the
//! fields beyond it as Elixir does: attribute and state metadata updates,
//! named values, the version of each value reference (the record version
//! that wrote it), priority, and the removal time of a Flow that became
//! terminal (the shard's clock plus its retention, not the client's clock).

use wf_application::commands::flow::history::HistoryEvent;
use wf_application::commands::flow::mutate::{Change, Mutation};
use wf_application::commands::flow::record::Include;
use wf_application::commands::flow::{Term, schedule, term};
use wf_application::commands::queue::{Partition, ServiceError};
use wf_consensus::group::RELEASES;
use wf_domain::lease::{ExtendLease, LeaseGuard, LeaseToken};
use wf_domain::policy::RetryOverride;
use wf_domain::retry::{JitterSample, PolicyRetry};
use wf_domain::value::DomainError;
use wf_domain::workflow::{Cancel, Operation, StepContinue, Terminal, Transition};
use wf_types::version::{Fence, TimestampMillis};

use super::super::command::RoundLog;
use super::flow::Executed;
use super::store::DirectAttempt;
use super::{Key, ShardState, flow_key, size};

mod direct;
mod meta;
mod packed;
mod release;

pub(crate) use packed::PackedMutationSpec;

use meta::updated_meta;

fn token(bytes: Option<&[u8]>) -> Result<Option<LeaseToken>, ServiceError> {
    bytes
        .map(|bytes| LeaseToken::new(bytes.to_vec()).map_err(ServiceError::Domain))
        .transpose()
}

fn guard(mutation: &Mutation) -> Result<LeaseGuard, ServiceError> {
    Ok(LeaseGuard {
        token: token(mutation.lease_token.as_deref())?
            .ok_or_else(|| ServiceError::flow("lease_token", "must be a non-empty string"))?,
        fence: Fence::new(mutation.fence),
    })
}

fn at(ms: Option<u64>) -> Option<TimestampMillis> {
    ms.map(TimestampMillis::new)
}

/// The domain operation of a mutation; a release comes here once the Flow was
/// released `max_releases` times, and is a retry (ADR-048).
fn operation(mutation: &Mutation, max_releases: u64) -> Result<Operation, ServiceError> {
    Ok(match &mutation.change {
        Change::Transition {
            from,
            to,
            run_at_ms,
            payload,
            ..
        } => Operation::Transition(Transition {
            from: from.clone(),
            to: to.clone(),
            fence: Fence::new(mutation.fence),
            lease_token: token(mutation.lease_token.as_deref())?,
            run_at: at(*run_at_ms),
            payload: payload.clone(),
        }),
        Change::StepContinue {
            from,
            to,
            lease_ms,
            worker,
            payload,
            ..
        } => Operation::StepContinue(StepContinue {
            guard: guard(mutation)?,
            from: from.clone(),
            to: to.clone(),
            worker: worker.clone(),
            lease_ms: *lease_ms,
            payload: payload.clone(),
        }),
        // Elixir always resolves the retry policy: an explicit time replaces
        // the computed one, and the retry limit still applies.
        Change::Retry {
            run_at_ms,
            payload,
            error,
            policy,
        } => Operation::RetryWithPolicy(PolicyRetry {
            guard: guard(mutation)?,
            run_at: at(*run_at_ms),
            policy_override: policy.clone(),
            jitter: JitterSample::new(0),
            payload: payload.clone(),
            error: error.clone(),
        }),
        Change::Release { run_at_ms, .. } => Operation::RetryWithPolicy(PolicyRetry {
            guard: guard(mutation)?,
            run_at: at(*run_at_ms),
            policy_override: RetryOverride::default(),
            jitter: JitterSample::new(0),
            payload: None,
            error: Some(release::past_limit(max_releases)?),
        }),
        Change::Complete {
            payload, result, ..
        } => Operation::Complete(Terminal {
            guard: guard(mutation)?,
            payload: payload.clone(),
            value: result.clone(),
        }),
        Change::Fail { payload, error, .. } => Operation::Fail(Terminal {
            guard: guard(mutation)?,
            payload: payload.clone(),
            value: error.clone(),
        }),
        Change::Cancel {
            expected_version,
            expect_state,
            reason,
            ..
        } => Operation::Cancel(Cancel {
            fence: Fence::new(mutation.fence),
            lease_token: token(mutation.lease_token.as_deref())?,
            expected_state: expect_state.clone(),
            expected_version: *expected_version,
            error: reason.clone(),
        }),
        Change::ExtendLease { lease_ms, .. } => Operation::ExtendLease(ExtendLease {
            guard: guard(mutation)?,
            lease_ms: *lease_ms,
        }),
    })
}

impl ShardState {
    /// Decides one mutation directly into `log`, taking the zero-clone delta
    /// WAL path whenever eligible and falling back to [`Self::mutate`]
    /// otherwise.
    pub(crate) fn mutate_into(
        &mut self,
        wall: u64,
        mutation: &Mutation,
        partition: Partition,
        log: &mut RoundLog,
    ) -> Result<Term, ServiceError> {
        if let DirectAttempt::Applied(reply) =
            self.try_mutate_direct(wall, mutation, &partition, log)?
        {
            return Ok(reply);
        }
        let (reply, logged) = self.mutate(wall, mutation, partition);
        log.extend(logged);
        reply
    }

    /// Decides one mutation; `wall` is the shard's committed time.
    pub(crate) fn mutate(
        &mut self,
        wall: u64,
        mutation: &Mutation,
        partition: Partition,
    ) -> Executed {
        // A completion or failure past the active-time limit fails the Flow
        // for it instead, as Elixir does (audit gap G21).
        let now = mutation.now_ms.unwrap_or(wall);
        if matches!(
            mutation.change,
            Change::Complete { .. } | Change::Fail { .. }
        ) && self.any_overdue(now)
        {
            let key: Key = flow_key(partition.clone(), mutation.id.clone());
            if self.warm(&key).is_ok() && self.overdue(&key, now) {
                let logged = self.time_out_one(wall, now, &key);
                let exceeded = ServiceError::rejected("ERR flow max_active_ms exceeded".to_owned());
                return (Err(exceeded), logged);
            }
        }
        match self.try_mutate(wall, mutation, partition) {
            Ok((reply, logged)) => (Ok(reply), logged),
            Err(error) => (Err(error), None),
        }
    }

    pub(super) fn try_mutate(
        &mut self,
        wall: u64,
        mutation: &Mutation,
        partition: Partition,
    ) -> Result<(Term, Option<super::Logged>), ServiceError> {
        if matches!(mutation.change, Change::Release { .. }) {
            self.require_level(RELEASES, "FLOW.RELEASE")?;
        }
        if mutation.id.starts_with(schedule::FLOW_ID_PREFIX.as_bytes()) {
            return Err(ServiceError::Domain(DomainError::ReservedId));
        }
        let now = mutation.now_ms.unwrap_or(wall);
        let key: Key = flow_key(partition, mutation.id.clone());
        self.warm(&key)?;
        let at = (&key.0, Some(&key));
        self.check_attached(mutation.reader.as_ref(), at, mutation.attached())?;
        let defaults = self.defaults();
        let entry = self
            .hot(&key)
            .ok_or_else(|| ServiceError::rejected("ERR flow not found".to_owned()))?;
        let logged = match self.decide_mutation(entry, mutation, now)? {
            None => None,
            Some(decided) => {
                let current = entry.meta.as_deref().unwrap_or(&defaults);
                let meta =
                    updated_meta((mutation, &key.0), current, (&entry.record, &decided), wall)?;
                let priority = match &mutation.change {
                    Change::Transition {
                        priority: Some(priority),
                        ..
                    } => *priority,
                    _ => entry.priority,
                };
                // Elixir's FIFO entry check: a transition or step must name
                // the partition; a retry need not.
                let explicit = match &mutation.change {
                    Change::Transition { .. } | Change::StepContinue { .. } => {
                        Some(mutation.partition_key.is_some())
                    }
                    _ => None,
                };
                if matches!(
                    mutation.change,
                    Change::Transition { .. }
                        | Change::StepContinue { .. }
                        | Change::Retry { .. }
                        | Change::Release { .. }
                ) {
                    self.fifo_entry(&decided.record, priority, explicit)?;
                }
                let mut event =
                    HistoryEvent::of(&decided.record, priority, &meta, (&key.0, &self.lists));
                let record = decided.describe(mutation, &mut event);
                if size::grows(mutation) {
                    let events = std::slice::from_ref(&event);
                    self.fits(&key, (&record, priority, Some(&meta)), events)?;
                }
                let was = self.put(
                    key.clone(),
                    (record, priority, Some(Box::new(meta))),
                    Some(&event),
                );
                let events = std::slice::from_ref(&event);
                Some(self.after_image_with_events(&key, events, was)?)
            }
        };
        Ok((self.mutation_reply(&key, mutation), logged))
    }

    fn mutation_reply(&self, key: &Key, mutation: &Mutation) -> Term {
        let record = || {
            self.record_term(key, &Include::default())
                .unwrap_or(Term::Nil)
        };
        match &mutation.change {
            Change::StepContinue { compact: true, .. } => self.compact_step_reply(&key.0, &key.1),
            Change::StepContinue { .. }
            | Change::ExtendLease {
                ok_on_success: false,
                ..
            } => record(),
            _ => term::Term::text("OK"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use wf_application::commands::flow::meta::Attributes;
    use wf_application::commands::flow::mutate::{Change, Mutation};
    use wf_application::commands::queue::{Partition, ServiceError};
    use wf_domain::value::DomainError;
    use wf_storage::cold::{ColdQueue, ColdStore};

    use super::super::super::level::Active;
    use super::super::ShardState;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    fn fresh_shard(active: Active) -> Result<ShardState, String> {
        let dir = std::env::temp_dir().join(format!(
            "wf-mutate-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let store = ColdStore::open(&dir).map_err(|e| format!("{e:?}"))?;
        let queue = Arc::new(ColdQueue::spawn(&store).map_err(|e| format!("{e:?}"))?);
        let mut state = ShardState::new(60_000, (store, queue, (16 * 1024, Duration::ZERO)));
        state.share_level(active);
        Ok(state)
    }

    fn release_mutation(id: &[u8]) -> Mutation {
        Mutation {
            id: id.to_vec(),
            partition_key: Some(b"p1".to_vec()),
            now_ms: None,
            fence: 1,
            lease_token: Some(b"tok".to_vec()),
            attributes_merge: Attributes::new(),
            attributes_delete: Vec::new(),
            state_meta: BTreeMap::new(),
            values: BTreeMap::new(),
            value_refs: BTreeMap::new(),
            drop_values: Vec::new(),
            override_values: Vec::new(),
            payload_ref: None,
            change: Change::Release {
                run_at_ms: None,
                reason: None,
            },
            reader: None,
        }
    }

    #[test]
    fn release_checks_format_level_and_reserved_id_before_flow_lookup() -> Result<(), String> {
        let part = Partition::Named(b"p1".to_vec());
        let mut grouped = fresh_shard(Active::grouped())?;
        let missing = release_mutation(b"no-such-flow");
        let err = grouped
            .try_mutate(1_000, &missing, part.clone())
            .err()
            .ok_or("expected format level error")?;
        assert!(
            err.to_string().contains("FLOW.RELEASE needs format level"),
            "unexpected error: {err}"
        );

        let mut alone = fresh_shard(Active::alone())?;
        let reserved = release_mutation(b"__ferricstore_schedule__:s1");
        let err = alone
            .try_mutate(1_000, &reserved, part)
            .err()
            .ok_or("expected reserved id error")?;
        assert_eq!(err, ServiceError::Domain(DomainError::ReservedId));
        Ok(())
    }
}
