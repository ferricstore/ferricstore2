//! Replay and follower apply dispatcher for compact delta WAL records.

use wf_application::commands::flow::effect::Credit;
use wf_application::commands::queue::ServiceError;
use wf_domain::workflow::Outcome;

use super::super::super::super::command::{DeltaLogged, Logged};
use super::super::super::super::image;
use super::super::super::signal::SignalDirectArgs;
use super::super::super::steps::StartAndClaimArgs;
use super::super::super::{ShardState, flow_key};
use super::CreateArgs;
use super::claim::ClaimArgs;
use super::complete::CompleteArgs;
use super::lifecycle::{DirectAttempt, ExtendLeaseArgs, StepContinueArgs};
use super::terminal::{CancelArgs, FailArgs};
use super::transition::{RetryArgs, TransitionArgs};

impl ShardState {
    fn replay_nonterminal(
        &mut self,
        delta: &DeltaLogged,
    ) -> Result<DirectAttempt<Outcome>, ServiceError> {
        match delta {
            DeltaLogged::ExtendLease {
                now,
                partition,
                id,
                token,
                fence,
                lease_ms,
            } => self.apply_extend_lease_direct(
                ExtendLeaseArgs {
                    now: *now,
                    partition,
                    id,
                    token,
                    fence: *fence,
                    lease_ms: *lease_ms,
                    replay: true,
                },
                None,
            ),
            DeltaLogged::Transition {
                now,
                partition,
                id,
                from,
                to,
                fence,
                token,
                run_at,
            } => self.apply_transition_direct(
                TransitionArgs {
                    now: *now,
                    partition,
                    id,
                    from,
                    to,
                    fence: *fence,
                    token: token.as_deref(),
                    run_at: *run_at,
                    replay: true,
                },
                None,
            ),
            DeltaLogged::StepContinue {
                now,
                partition,
                id,
                from,
                to,
                token,
                fence,
                lease_ms,
                worker,
            } => self.apply_step_continue_direct(
                StepContinueArgs {
                    now: *now,
                    partition,
                    id,
                    from,
                    to,
                    token,
                    fence: *fence,
                    lease_ms: *lease_ms,
                    worker: worker.as_deref(),
                    replay: true,
                },
                None,
            ),
            DeltaLogged::Retry {
                now,
                partition,
                id,
                token,
                fence,
                run_at,
                error,
            } => self.apply_retry_direct(
                RetryArgs {
                    now: *now,
                    partition,
                    id,
                    token,
                    fence: *fence,
                    explicit_run_at: None,
                    committed_run_at: Some(*run_at),
                    error: error.clone(),
                    replay: true,
                },
                None,
            ),
            DeltaLogged::Fail { .. }
            | DeltaLogged::Cancel { .. }
            | DeltaLogged::Signal { .. }
            | DeltaLogged::ClaimCredited { .. }
            | DeltaLogged::StartAndClaim { .. }
            | DeltaLogged::Limit(_) => Ok(DirectAttempt::Fallback),
        }
    }

    /// Applies one decoded compact delta WAL record during replay or follower apply.
    pub(in super::super::super) fn apply_delta(
        &mut self,
        delta: &DeltaLogged,
    ) -> Result<Outcome, ServiceError> {
        let applied = match delta {
            DeltaLogged::Signal {
                now,
                partition,
                id,
                signal,
                transition_to,
                run_at,
            } => self.apply_signal_direct(
                SignalDirectArgs {
                    now: *now,
                    partition,
                    id,
                    signal,
                    if_state: &[],
                    transition_to: transition_to.as_deref(),
                    run_at: *run_at,
                    replay: true,
                },
                None,
            )?,
            DeltaLogged::Fail {
                now,
                partition,
                id,
                token,
                fence,
                error,
            } => self.apply_fail_direct(
                FailArgs {
                    now: *now,
                    partition,
                    id,
                    token,
                    fence: *fence,
                    error: error.clone(),
                    replay: true,
                },
                None,
            )?,
            DeltaLogged::Cancel {
                now,
                partition,
                id,
                fence,
                token,
                reason,
            } => self.apply_cancel_direct(
                CancelArgs {
                    now: *now,
                    partition,
                    id,
                    fence: *fence,
                    token: token.as_deref(),
                    expected_state: None,
                    expected_version: None,
                    reason: reason.clone(),
                    replay: true,
                },
                None,
            )?,
            DeltaLogged::ClaimCredited { .. } | DeltaLogged::StartAndClaim { .. } => {
                return self.replay_claim_or_start(delta);
            }
            DeltaLogged::Limit(limit) => return self.apply_limit_delta(limit),
            other => self.replay_nonterminal(other)?,
        };
        match applied {
            DirectAttempt::Applied(outcome) => Ok(outcome),
            DirectAttempt::Fallback => Err(ServiceError::Unavailable),
        }
    }

    fn replay_claim_or_start(&mut self, delta: &DeltaLogged) -> Result<Outcome, ServiceError> {
        match delta {
            DeltaLogged::StartAndClaim {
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
                now: *now,
                partition: partition.clone(),
                id: id.clone(),
                flow_type,
                state,
                worker,
                lease_ms: *lease_ms,
                payload: payload.clone(),
                priority: *priority,
            }),
            DeltaLogged::ClaimCredited {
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
            } => {
                let outcome = self.apply_claim_direct(super::claim::ClaimArgs {
                    slot: None,
                    now: *now,
                    partition,
                    id,
                    expected_state,
                    worker,
                    worker_arc: None,
                    token,
                    lease_ms: *lease_ms,
                    reclaim: *reclaim,
                })?;
                if outcome == Outcome::Changed {
                    let _ = self.stamp_credit_in_place(
                        (partition, id),
                        *reclaim,
                        Credit {
                            scope: scope.clone(),
                            shard_id: *shard_id,
                            reservation_id: reservation_id.clone(),
                        },
                    );
                }
                Ok(outcome)
            }
            _ => Err(ServiceError::Unavailable),
        }
    }

    /// Applies a change that stores state as logged, such as a sweep, a shared
    /// value or an after-image; `None` for a change the reducer decides.
    fn apply_stored(&mut self, logged: &Logged) -> Option<Result<Outcome, ServiceError>> {
        Some(match logged {
            // The logged `now` bounds no pruning: a cleanup's may be its client's,
            // ahead of the clock. A follower drains what left with its exports,
            // and a leader prunes by its own clock.
            Logged::Expire { keys, .. } => Ok(self.expire(keys, None)),
            Logged::Shared {
                partition,
                reference,
                bytes,
                expires_at,
            } => {
                self.store_shared(
                    partition.clone(),
                    reference.clone(),
                    bytes.clone(),
                    *expires_at,
                );
                Ok(Outcome::Changed)
            }
            Logged::Put { image: bytes, .. } => {
                let Some(r) = self.read_change(bytes) else {
                    return Some(Err(ServiceError::Unavailable));
                };
                let hist = r.history.map(image::Carried::events).unwrap_or_default();
                self.put_logged(
                    flow_key(r.partition, r.id),
                    (r.record, r.priority, r.meta.map(Box::new)),
                    &hist,
                );
                Ok(Outcome::Changed)
            }
            Logged::Policy {
                flow_type,
                generation,
                policy,
            } => self
                .restore_policy(flow_type, *generation, policy)
                .map(|()| Outcome::Changed),
            Logged::Governance {
                kind, name, value, ..
            } => self.restore_governance(*kind, name, value.clone()),
            Logged::Level(level) => self.take_level(*level),
            Logged::Restored(restored) => self.put_restored(restored),
            Logged::Unnamed { .. } => self.drop_unnamed(logged),
            Logged::Marker { .. } => Ok(Outcome::NotEligible),
            Logged::Group(changes) => changes
                .iter()
                .map(|change| self.apply(change))
                .find(Result::is_err)
                .unwrap_or(Ok(Outcome::Changed)),
            Logged::Raw(bytes) => Logged::decode(bytes)
                .ok_or(ServiceError::Unavailable)
                .and_then(|decoded| self.apply(&decoded)),
            Logged::Create { .. }
            | Logged::Claim { .. }
            | Logged::Complete { .. }
            | Logged::Delta(_) => return None,
        })
    }

    /// Applies one change through the reducer and stores its write.
    pub(crate) fn apply(&mut self, logged: &Logged) -> Result<Outcome, ServiceError> {
        if let Some(applied) = self.apply_stored(logged) {
            return applied;
        }
        match logged {
            Logged::Create {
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
                    now: *now,
                    partition: partition.clone(),
                    id: id.clone(),
                    flow_type,
                    state,
                    run_at: *run_at,
                    payload: payload.clone(),
                    priority: *priority,
                },
                None,
            ),
            Logged::Claim {
                now,
                partition,
                id,
                expected_state,
                worker,
                token,
                lease_ms,
                reclaim,
            } => self.apply_claim_direct(ClaimArgs {
                slot: None,
                now: *now,
                partition,
                id,
                expected_state,
                worker,
                worker_arc: None,
                token,
                lease_ms: *lease_ms,
                reclaim: *reclaim,
            }),
            Logged::Complete {
                now,
                partition,
                id,
                token,
                fence,
                result,
            } => self.apply_complete_direct(
                CompleteArgs {
                    now: *now,
                    partition,
                    id,
                    token,
                    fence: *fence,
                    result: result.clone(),
                },
                None,
            ),
            Logged::Delta(delta) => self.apply_delta(delta),
            _ => Ok(Outcome::NotEligible),
        }
    }
}
