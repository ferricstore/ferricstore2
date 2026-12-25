//! Direct in-place fast path for [`ShardState::mutate_into`]: routes eligible
//! single-Flow lifecycle mutations through the zero-clone direct reducers and
//! compact delta WAL records (`16..=21`), falling back cleanly to
//! [`ShardState::try_mutate`] for any metadata, policy, FIFO, or cold-stub case.

use wf_application::commands::flow::Term;
use wf_application::commands::flow::mutate::{Change, Mutation};
use wf_application::commands::flow::record::Include;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::policy::RetryOverride;
use wf_domain::value::DomainError;
use wf_domain::workflow::Outcome;

use super::super::super::command::RoundLog;
use super::super::key::KeyRef;
use super::super::store::{
    CancelArgs, CompleteArgs, DirectAttempt, ExtendLeaseArgs, FailArgs, RetryArgs,
    StepContinueArgs, TransitionArgs,
};
use super::super::{Key, ShardState, flow_key};

fn map_direct(
    result: Result<DirectAttempt<Outcome>, ServiceError>,
    on_applied: impl FnOnce() -> Term,
) -> Result<DirectAttempt<Term>, ServiceError> {
    match result {
        Ok(DirectAttempt::Applied(_)) => Ok(DirectAttempt::Applied(on_applied())),
        Ok(DirectAttempt::Fallback) | Err(ServiceError::Domain(DomainError::NotFound)) => {
            Ok(DirectAttempt::Fallback)
        }
        Err(err) => Err(err),
    }
}

impl ShardState {
    /// Builds the compact 4-element `STEP_CONTINUE` reply directly from the hot
    /// record without materializing a full `record_term()` map.
    pub(super) fn compact_step_reply(&self, partition: &Partition, id: &[u8]) -> Term {
        let Some((key, entry)) = self.hot_kv(&KeyRef::new(partition, id)) else {
            return Term::List(vec![Term::Nil, Term::Nil, Term::Nil, Term::Nil]);
        };
        let lease_token = entry.record.lease().map_or(Term::Nil, |lease| {
            Term::Bin(lease.token.as_bytes().to_vec())
        });
        Term::List(vec![
            Term::Bin(key.1.to_vec()),
            Term::Bin(key.0.name().to_vec()),
            lease_token,
            Term::int(entry.record.fence().get()),
        ])
    }

    fn record_reply(&self, partition: &Partition, id: &[u8]) -> Term {
        let key: Key = flow_key(partition.clone(), id.to_vec());
        self.record_term(&key, &Include::default())
            .unwrap_or(Term::Nil)
    }

    fn direct_extend_lease(
        &mut self,
        now: u64,
        mutation: &Mutation,
        partition: &Partition,
        (lease_ms, ok_on_success): (u64, bool),
        log: &mut RoundLog,
    ) -> Result<DirectAttempt<Term>, ServiceError> {
        let Some(token) = mutation.lease_token.as_deref().filter(|t| !t.is_empty()) else {
            return Ok(DirectAttempt::Fallback);
        };
        let res = self.apply_extend_lease_direct(
            ExtendLeaseArgs {
                now,
                partition,
                id: &mutation.id,
                token,
                fence: mutation.fence,
                lease_ms,
                replay: false,
            },
            Some(log),
        );
        map_direct(res, || {
            if ok_on_success {
                Term::text("OK")
            } else {
                self.record_reply(partition, &mutation.id)
            }
        })
    }

    fn direct_step_continue(
        &mut self,
        now: u64,
        mutation: &Mutation,
        partition: &Partition,
        (from, to, lease_ms, worker, compact): (&[u8], &[u8], u64, Option<&[u8]>, bool),
        log: &mut RoundLog,
    ) -> Result<DirectAttempt<Term>, ServiceError> {
        let Some(token) = mutation.lease_token.as_deref().filter(|t| !t.is_empty()) else {
            return Ok(DirectAttempt::Fallback);
        };
        let res = self.apply_step_continue_direct(
            StepContinueArgs {
                now,
                partition,
                id: &mutation.id,
                from,
                to,
                token,
                fence: mutation.fence,
                lease_ms,
                worker,
                replay: false,
            },
            Some(log),
        );
        map_direct(res, || {
            if compact {
                self.compact_step_reply(partition, &mutation.id)
            } else {
                self.record_reply(partition, &mutation.id)
            }
        })
    }

    /// Attempts to execute `mutation` directly in place, appending its compact
    /// delta WAL record into `log` if changed. Returns `Fallback` without
    /// mutating anything when `mutation` or the target Flow requires the full
    /// `try_mutate` path.
    pub(in super::super) fn try_mutate_direct(
        &mut self,
        wall: u64,
        mutation: &Mutation,
        partition: &Partition,
        log: &mut RoundLog,
    ) -> Result<DirectAttempt<Term>, ServiceError> {
        if mutation.has_meta_updates() {
            return Ok(DirectAttempt::Fallback);
        }
        let now = mutation.now_ms.unwrap_or(wall);
        match &mutation.change {
            Change::ExtendLease {
                lease_ms,
                ok_on_success,
                ..
            } => {
                self.direct_extend_lease(now, mutation, partition, (*lease_ms, *ok_on_success), log)
            }
            Change::StepContinue {
                from,
                to,
                lease_ms,
                worker,
                payload: None,
                compact,
                ..
            } => self.direct_step_continue(
                now,
                mutation,
                partition,
                (from, to, *lease_ms, worker.as_deref(), *compact),
                log,
            ),
            Change::Transition {
                from,
                to,
                run_at_ms,
                priority: None,
                payload: None,
            } => self.direct_transition(now, mutation, partition, (from, to, *run_at_ms), log),
            Change::Complete {
                payload: None,
                result: None,
                ttl_ms: None,
            } if mutation.now_ms.is_none() => self.direct_complete(now, mutation, partition, log),
            Change::Fail {
                payload: None,
                error,
                ttl_ms: None,
            } if mutation.now_ms.is_none() => {
                self.direct_fail(now, mutation, partition, error.as_ref(), log)
            }
            Change::Retry {
                run_at_ms,
                payload: None,
                error,
                policy,
            } if *policy == RetryOverride::default() => {
                self.direct_retry(now, mutation, partition, (*run_at_ms, error.as_ref()), log)
            }
            Change::Cancel {
                expected_version,
                expect_state,
                reason,
                ttl_ms: None,
            } if mutation.now_ms.is_none() => self.direct_cancel(
                now,
                mutation,
                partition,
                (*expected_version, expect_state.as_deref(), reason.as_ref()),
                log,
            ),
            _ => Ok(DirectAttempt::Fallback),
        }
    }

    fn direct_transition(
        &mut self,
        now: u64,
        mutation: &Mutation,
        partition: &Partition,
        (from, to, run_at): (&[u8], &[u8], Option<u64>),
        log: &mut RoundLog,
    ) -> Result<DirectAttempt<Term>, ServiceError> {
        let token = mutation.lease_token.as_deref();
        if token.is_some_and(<[u8]>::is_empty) {
            return Ok(DirectAttempt::Fallback);
        }
        let res = self.apply_transition_direct(
            TransitionArgs {
                now,
                partition,
                id: &mutation.id,
                from,
                to,
                fence: mutation.fence,
                token,
                run_at,
                replay: false,
            },
            Some(log),
        );
        map_direct(res, || Term::text("OK"))
    }

    fn direct_complete(
        &mut self,
        now: u64,
        mutation: &Mutation,
        partition: &Partition,
        log: &mut RoundLog,
    ) -> Result<DirectAttempt<Term>, ServiceError> {
        let Some(token) = mutation.lease_token.as_deref().filter(|t| !t.is_empty()) else {
            return Ok(DirectAttempt::Fallback);
        };
        let res = self.try_complete_direct(
            &CompleteArgs {
                now,
                partition,
                id: &mutation.id,
                token,
                fence: mutation.fence,
                result: None,
            },
            Some(log),
        );
        map_direct(res, || Term::text("OK"))
    }

    fn direct_fail(
        &mut self,
        now: u64,
        mutation: &Mutation,
        partition: &Partition,
        error: Option<&Vec<u8>>,
        log: &mut RoundLog,
    ) -> Result<DirectAttempt<Term>, ServiceError> {
        let Some(token) = mutation.lease_token.as_deref().filter(|t| !t.is_empty()) else {
            return Ok(DirectAttempt::Fallback);
        };
        let res = self.apply_fail_direct(
            FailArgs {
                now,
                partition,
                id: &mutation.id,
                token,
                fence: mutation.fence,
                error: error.cloned(),
                replay: false,
            },
            Some(log),
        );
        map_direct(res, || Term::text("OK"))
    }

    fn direct_retry(
        &mut self,
        now: u64,
        mutation: &Mutation,
        partition: &Partition,
        (explicit_run_at, error): (Option<u64>, Option<&Vec<u8>>),
        log: &mut RoundLog,
    ) -> Result<DirectAttempt<Term>, ServiceError> {
        let Some(token) = mutation.lease_token.as_deref().filter(|t| !t.is_empty()) else {
            return Ok(DirectAttempt::Fallback);
        };
        let res = self.apply_retry_direct(
            RetryArgs {
                now,
                partition,
                id: &mutation.id,
                token,
                fence: mutation.fence,
                explicit_run_at,
                committed_run_at: None,
                error: error.cloned(),
                replay: false,
            },
            Some(log),
        );
        map_direct(res, || Term::text("OK"))
    }

    fn direct_cancel(
        &mut self,
        now: u64,
        mutation: &Mutation,
        partition: &Partition,
        (expected_version, expected_state, reason): (Option<u64>, Option<&[u8]>, Option<&Vec<u8>>),
        log: &mut RoundLog,
    ) -> Result<DirectAttempt<Term>, ServiceError> {
        let token = mutation.lease_token.as_deref();
        if token.is_some_and(<[u8]>::is_empty) {
            return Ok(DirectAttempt::Fallback);
        }
        let res = self.apply_cancel_direct(
            CancelArgs {
                now,
                partition,
                id: &mutation.id,
                fence: mutation.fence,
                token,
                expected_state,
                expected_version,
                reason: reason.cloned(),
                replay: false,
            },
            Some(log),
        );
        map_direct(res, || Term::text("OK"))
    }
}
