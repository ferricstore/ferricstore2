//! Zero-allocation raw WAL record replay dispatcher for replicated followers.

use std::sync::Arc;

use wf_application::commands::flow::effect::Credit;
use wf_application::commands::queue::ServiceError;
use wf_domain::workflow::Outcome;

use super::super::super::super::command::Logged;
use super::super::super::super::command::borrowed::{BorrowedRecord, decode_borrowed};
use super::super::super::ShardState;
use super::super::super::signal::SignalDirectArgs;
use super::super::super::steps::StartAndClaimArgs;
use super::CreateArgs;
use super::claim::ClaimArgs;
use super::complete::CompleteArgs;
use super::lifecycle::{DirectAttempt, ExtendLeaseArgs, StepContinueArgs};
use super::terminal::{CancelArgs, FailArgs};
use super::transition::{RetryArgs, TransitionArgs};

#[cfg(test)]
mod tests;

fn finish_direct(
    applied: Result<DirectAttempt<Outcome>, ServiceError>,
) -> Result<Outcome, ServiceError> {
    match applied? {
        DirectAttempt::Applied(outcome) => Ok(outcome),
        DirectAttempt::Fallback => Err(ServiceError::Unavailable),
    }
}

fn cached_worker_arc<'a>(cache: &'a mut Option<Arc<[u8]>>, worker: &[u8]) -> &'a Arc<[u8]> {
    let matches = cache.as_deref() == Some(worker);
    if !matches {
        *cache = Some(Arc::from(worker));
    }
    cache.get_or_insert_with(|| Arc::from(worker))
}

impl ShardState {
    /// Decodes and applies one raw WAL record directly from its framed bytes,
    /// avoiding owned `Logged` allocations on hot-path lifecycle tags.
    #[cfg(test)]
    pub(crate) fn apply_raw_record(&mut self, record: &[u8]) -> Result<Outcome, ServiceError> {
        let mut cache = None;
        self.apply_raw_record_cached(record, &mut cache)
    }

    /// Decodes and applies one raw WAL record, sharing `worker_cache` across
    /// consecutive claims by the same worker inside one follower replay batch.
    pub(crate) fn apply_raw_record_cached(
        &mut self,
        record: &[u8],
        worker_cache: &mut Option<Arc<[u8]>>,
    ) -> Result<Outcome, ServiceError> {
        let Ok(decoded) = decode_borrowed(record) else {
            return Err(ServiceError::Unavailable);
        };
        let Some(borrowed) = decoded else {
            let Some(logged) = Logged::decode(record) else {
                return Err(ServiceError::Unavailable);
            };
            return self.apply(&logged);
        };
        match borrowed {
            BorrowedRecord::Create {
                now,
                partition,
                id,
                flow_type,
                state,
                run_at,
                payload,
                priority,
            } => self.apply_create_direct(
                CreateArgs {
                    now,
                    partition,
                    id: id.to_vec(),
                    flow_type,
                    state,
                    run_at,
                    payload: payload.map(<[u8]>::to_vec),
                    priority,
                },
                None,
            ),
            BorrowedRecord::Claim {
                now,
                partition,
                id,
                expected_state,
                worker,
                token,
                lease_ms,
                reclaim,
            } => {
                let worker_arc = cached_worker_arc(worker_cache, worker);
                self.apply_claim_direct(ClaimArgs {
                    slot: None,
                    now,
                    partition: &partition,
                    id,
                    expected_state,
                    worker,
                    worker_arc: Some(worker_arc),
                    token,
                    lease_ms,
                    reclaim,
                })
            }
            BorrowedRecord::Complete {
                now,
                partition,
                id,
                token,
                fence,
                result,
            } => self.apply_complete_direct(
                CompleteArgs {
                    now,
                    partition: &partition,
                    id,
                    token,
                    fence,
                    result: result.map(<[u8]>::to_vec),
                },
                None,
            ),
            other @ BorrowedRecord::ClaimCredited { .. } => {
                self.apply_claim_credited_raw(other, worker_cache)
            }
            BorrowedRecord::Limit(limit) => self.apply_limit_borrowed(&limit),
            other => self.apply_borrowed_delta(other),
        }
    }

    fn apply_claim_credited_raw(
        &mut self,
        borrowed: BorrowedRecord<'_>,
        worker_cache: &mut Option<Arc<[u8]>>,
    ) -> Result<Outcome, ServiceError> {
        let BorrowedRecord::ClaimCredited {
            now,
            partition,
            id,
            expected_state,
            worker,
            token,
            lease_ms,
            reclaim,
            scope,
            shard_id,
            reservation_id,
        } = borrowed
        else {
            return Err(ServiceError::Unavailable);
        };
        let worker_arc = cached_worker_arc(worker_cache, worker);
        let outcome = self.apply_claim_direct(ClaimArgs {
            slot: None,
            now,
            partition: &partition,
            id,
            expected_state,
            worker,
            worker_arc: Some(worker_arc),
            token,
            lease_ms,
            reclaim,
        })?;
        if outcome == Outcome::Changed {
            let _ = self.stamp_credit_in_place(
                (&partition, id),
                reclaim,
                Credit {
                    scope: scope.to_vec(),
                    shard_id,
                    reservation_id: reservation_id.to_vec(),
                },
            );
        }
        Ok(outcome)
    }

    fn apply_borrowed_delta(
        &mut self,
        borrowed: BorrowedRecord<'_>,
    ) -> Result<Outcome, ServiceError> {
        match borrowed {
            BorrowedRecord::ExtendLease {
                now,
                partition,
                id,
                token,
                fence,
                lease_ms,
            } => finish_direct(self.apply_extend_lease_direct(
                ExtendLeaseArgs {
                    now,
                    partition: &partition,
                    id,
                    token,
                    fence,
                    lease_ms,
                    replay: true,
                },
                None,
            )),
            BorrowedRecord::Transition {
                now,
                partition,
                id,
                from,
                to,
                fence,
                token,
                run_at,
            } => finish_direct(self.apply_transition_direct(
                TransitionArgs {
                    now,
                    partition: &partition,
                    id,
                    from,
                    to,
                    fence,
                    token,
                    run_at,
                    replay: true,
                },
                None,
            )),
            BorrowedRecord::StepContinue {
                now,
                partition,
                id,
                from,
                to,
                token,
                fence,
                lease_ms,
                worker,
            } => finish_direct(self.apply_step_continue_direct(
                StepContinueArgs {
                    now,
                    partition: &partition,
                    id,
                    from,
                    to,
                    token,
                    fence,
                    lease_ms,
                    worker,
                    replay: true,
                },
                None,
            )),
            BorrowedRecord::Signal {
                now,
                partition,
                id,
                signal,
                transition_to,
                run_at,
            } => finish_direct(self.apply_signal_direct(
                SignalDirectArgs {
                    now,
                    partition: &partition,
                    id,
                    signal,
                    if_state: &[],
                    transition_to,
                    run_at,
                    replay: true,
                },
                None,
            )),
            other => self.apply_borrowed_terminal_or_retry(other),
        }
    }

    fn apply_borrowed_terminal_or_retry(
        &mut self,
        borrowed: BorrowedRecord<'_>,
    ) -> Result<Outcome, ServiceError> {
        match borrowed {
            BorrowedRecord::StartAndClaim {
                now,
                partition,
                id,
                flow_type,
                state,
                worker,
                lease_ms,
                payload,
                priority,
            } => self.apply_start_and_claim_direct(StartAndClaimArgs {
                now,
                partition,
                id: id.to_vec(),
                flow_type,
                state,
                worker,
                lease_ms,
                payload: payload.map(<[u8]>::to_vec),
                priority,
            }),
            BorrowedRecord::Retry {
                now,
                partition,
                id,
                token,
                fence,
                run_at,
                error,
            } => finish_direct(self.apply_retry_direct(
                RetryArgs {
                    now,
                    partition: &partition,
                    id,
                    token,
                    fence,
                    explicit_run_at: None,
                    committed_run_at: Some(run_at),
                    error: error.map(<[u8]>::to_vec),
                    replay: true,
                },
                None,
            )),
            BorrowedRecord::Fail {
                now,
                partition,
                id,
                token,
                fence,
                error,
            } => finish_direct(self.apply_fail_direct(
                FailArgs {
                    now,
                    partition: &partition,
                    id,
                    token,
                    fence,
                    error: error.map(<[u8]>::to_vec),
                    replay: true,
                },
                None,
            )),
            BorrowedRecord::Cancel {
                now,
                partition,
                id,
                fence,
                token,
                reason,
            } => finish_direct(self.apply_cancel_direct(
                CancelArgs {
                    now,
                    partition: &partition,
                    id,
                    fence,
                    token,
                    expected_state: None,
                    expected_version: None,
                    reason: reason.map(<[u8]>::to_vec),
                    replay: true,
                },
                None,
            )),
            _ => Err(ServiceError::Unavailable),
        }
    }
}
