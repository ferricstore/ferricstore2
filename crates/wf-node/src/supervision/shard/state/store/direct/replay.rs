//! Replay and follower apply dispatcher for compact delta WAL records.

use wf_application::commands::queue::ServiceError;
use wf_domain::workflow::Outcome;

use super::super::super::super::command::DeltaLogged;
use super::super::super::ShardState;
use super::super::super::signal::SignalDirectArgs;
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
            DeltaLogged::Fail { .. } | DeltaLogged::Cancel { .. } | DeltaLogged::Signal { .. } => {
                Ok(DirectAttempt::Fallback)
            }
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
            other => self.replay_nonterminal(other)?,
        };
        match applied {
            DirectAttempt::Applied(outcome) => Ok(outcome),
            DirectAttempt::Fallback => Err(ServiceError::Unavailable),
        }
    }
}
