//! Applying one shard request (ADR-011, ADR-014): each decides its change
//! on the shard state, adds it to the round's log, and returns what to call
//! once the round is durable.

mod capture;
mod limit;
mod packed;
mod role;

use std::sync::Arc;

use wf_application::commands::flow::cleanup::Cleaned;
use wf_application::commands::queue::{CompleteFlow, NewFlow, Partition, ServiceError};

use super::super::completer::{Finish, ShardOutcomes};
use super::command::RoundLog;
use super::state::{self, ShardState};
use super::{Done, RenewFirst, Request};
pub(crate) use capture::Capture;
pub(crate) use limit::LimitOp;
use packed::{complete_and_claim_packed, complete_packed, create_packed, mutate_packed};
use role::role_change;

/// Collects sparse errors from `items`, avoiding any allocation on all-OK.
fn collect_outcomes<I>(
    count: usize,
    items: I,
    mut run: impl FnMut(I::Item) -> (usize, Result<(), ServiceError>),
) -> ShardOutcomes
where
    I: IntoIterator,
{
    let mut errors = Vec::new();
    for item in items {
        let (position, outcome) = run(item);
        if let Err(error) = outcome {
            errors.push((position, error));
        }
    }
    if errors.is_empty() {
        ShardOutcomes::AllOk(count)
    } else {
        ShardOutcomes::WithErrors { count, errors }
    }
}

/// Completes fast-path Flows; outcomes keep their positions without allocating
/// on the all-OK hot path.
fn complete(
    state: &mut ShardState,
    now: u64,
    items: Vec<(usize, CompleteFlow, Partition)>,
    log: &mut RoundLog,
) -> ShardOutcomes {
    collect_outcomes(items.len(), items, |(position, completion, partition)| {
        (
            position,
            state.complete_into(now, completion, &partition, log),
        )
    })
}

/// `FLOW.RETENTION_CLEANUP` on this shard; replies once durable.
fn cleanup(
    state: &mut ShardState,
    (wall, now_ms): (u64, Option<u64>),
    limit: u64,
    log: &mut RoundLog,
    done: Done<Cleaned>,
) -> Finish {
    let (cleaned, changes) = state.cleanup(wall, now_ms.unwrap_or(wall), limit);
    log.extend(changes);
    Finish::boxed(move |durable| done(durable.map(|()| cleaned)))
}

/// Creates fast-path Flows of one shape; outcomes keep their positions without
/// allocating on the all-OK hot path.
fn create(
    state: &mut ShardState,
    now: u64,
    shape: (&[u8], &[u8], Option<u64>, u8),
    items: Vec<(usize, NewFlow, Partition)>,
    log: &mut RoundLog,
) -> ShardOutcomes {
    collect_outcomes(items.len(), items, |(position, flow, partition)| {
        (
            position,
            state.create_into(now, shape, flow, partition, log),
        )
    })
}

/// A change to one user on shard 0 (ADR-030), answered once durable.
fn user(
    state: &mut ShardState,
    change: state::UserChange,
    log: &mut RoundLog,
    done: Done<wf_application::commands::flow::Term>,
) -> Finish {
    let (result, change) = state.user_command(change);
    log.extend(change);
    Finish::boxed(move |durable| done(durable.and(result)))
}

/// A schedule request on this shard; replies once durable.
fn schedule(
    state: &mut ShardState,
    (op, now): (state::ScheduleOp, u64),
    log: &mut RoundLog,
    done: Done<state::ScheduleReply>,
) -> Finish {
    let (result, changes) = state.schedule_op(op, now);
    log.extend(changes);
    Finish::boxed(move |durable| done(durable.and(result)))
}

/// A claim, governed or not; its Flows are answered once durable. One that
/// took none is answered at once, as a peek is: that there was nothing to
/// take promises nothing, whatever becomes of the changes before it, so a
/// worker that asks for work does not wait for the disk (ADR-065).
fn claim(state: &mut ShardState, now: u64, request: Request, log: &mut RoundLog) -> Option<Finish> {
    match request {
        Request::Claim {
            request,
            limit,
            partitions,
            credits,
            done,
        } => {
            let taken = state.claim(
                now,
                &request,
                (limit, credits.as_deref()),
                partitions.as_deref(),
            );
            log.extend(taken.logged);
            if taken.claimed.is_empty() {
                done(Ok(taken.claimed));
                return None;
            }
            Some(Finish::Claim(done, taken.claimed))
        }
        Request::ClaimPacked {
            request,
            limit,
            partitions,
            credits,
            done,
        } => {
            let claimed = state.claim_packed(
                now,
                &request,
                (limit, credits.as_deref()),
                partitions.as_deref(),
                log,
            );
            if claimed.is_empty() {
                done(Ok(claimed));
                return None;
            }
            Some(Finish::ClaimPacked(done, claimed))
        }
        _ => None,
    }
}

/// Applies one non-queue Flow or batch request (`Flow`, `Policy`, `RunSteps`,
/// `ValueRead`, `CreateBatch`, `FlowBatch`).
fn handle_extended(
    state: &mut ShardState,
    now: u64,
    request: Request,
    (log, renew): (&mut RoundLog, &RenewFirst),
) -> Option<Finish> {
    let finish = match request {
        Request::Flow {
            command,
            partition,
            done,
        } => {
            // A governed Flow's credit lease is renewed before its own
            // lease is extended (audit G54); the extension waits for it.
            if let Some(renewal) = state.unrenewed_extension(now, &command, &partition) {
                let renew = Arc::clone(renew);
                return Some(Finish::boxed(
                    move |durable: Result<(), ServiceError>| match durable {
                        Ok(()) => renew(renewal, command, partition, done),
                        Err(error) => done(Err(error)),
                    },
                ));
            }
            let again = state.on_place_taken_again(&command, &partition);
            let result = state.execute_into(now, *command, partition, log);
            if let Some(credit) = again.filter(|_| result.is_ok()) {
                state.place_taken_again(&credit);
            }
            Finish::Flow(done, result)
        }
        Request::Policy { command, done } => {
            let (result, change) = state.policy_command(command);
            log.extend(change);
            Finish::boxed(move |durable| done(durable.and(result)))
        }
        Request::Raise { level, done } => {
            log.extend(state.raise_level(level));
            Finish::boxed(done)
        }
        Request::RunSteps { spec, items, done } => {
            let (outcomes, changes) = state.run_steps(now, &spec, items);
            log.extend(changes);
            Finish::boxed(move |durable| done(durable.map(|()| outcomes)))
        }
        Request::ValueRead {
            refs,
            reader,
            max_bytes,
            done,
        } => {
            let values = state
                .check_values_read(reader.as_ref(), &refs)
                .map(|()| state.read_values(now, refs, max_bytes));
            Finish::boxed(move |durable| done(durable.and(values)))
        }
        Request::CreateBatch { items, unit, done } => {
            let replies = state.create_batch_into(now, items, unit, log);
            Finish::boxed(move |durable| done(durable.map(|()| replies)))
        }
        Request::FlowBatch { items, unit, done } => {
            let replies = state.mutate_batch_into(now, items, unit, log);
            Finish::boxed(move |durable| done(durable.map(|()| replies)))
        }
        Request::GetEncoded {
            id,
            reader,
            include,
            partition,
            done,
        } => {
            let result = state
                .check_flow_type(reader.as_ref(), &id, &partition)
                .and_then(|()| state.get_flow_encoded(now, &id, &include, &partition));
            Finish::EncodedGet(done, result)
        }
        Request::HistoryEncoded {
            query,
            partition,
            done,
        } => {
            let result = state.history_encoded(&query, &partition);
            Finish::EncodedHistory(done, result)
        }
        Request::QueryEncoded {
            query,
            partition,
            compact,
            done,
        } => {
            let result = state.query_encoded(&query, &partition, now, compact);
            Finish::EncodedQuery(done, result)
        }
        Request::Limit(op) => return limit::handle(state, now, op, log),
        Request::VerifyCold { done } => {
            let verified = state
                .verify_cold()
                .map_err(|error| ServiceError::rejected(error.to_string()));
            Finish::boxed(move |durable| done(durable.and(verified)))
        }
        other => {
            other.fail(ServiceError::Unavailable);
            return None;
        }
    };
    Some(finish)
}

/// Applies one request; returns what to call after the round is durable, or
/// `None` when it was answered already.
pub(super) fn handle(
    state: &mut ShardState,
    (index, now): (u16, u64),
    request: Request,
    (log, renew): (&mut RoundLog, &RenewFirst),
) -> Option<Finish> {
    let finish: Finish = match request {
        Request::Capture(capture) => capture.of(state, (index, now), log),
        Request::Create {
            flow_type,
            state: initial,
            run_at_ms,
            priority,
            items,
            done,
        } => {
            let shape = (&*flow_type, &*initial, run_at_ms, priority);
            Finish::Outcomes(done, create(state, now, shape, items, log))
        }
        Request::CreatePacked {
            data,
            flow_type,
            state: initial,
            run_at_ms,
            priority,
            items,
            done,
        } => {
            let shape = (
                flow_type.slice(&data),
                initial.slice(&data),
                run_at_ms,
                priority,
            );
            Finish::Outcomes(done, create_packed(state, now, &data, shape, items, log))
        }
        request @ (Request::Claim { .. } | Request::ClaimPacked { .. }) => {
            claim(state, now, request, log)?
        }
        Request::Peek {
            request,
            limit,
            partitions,
            done,
        } => {
            done(state.peek(now, &request, limit, partitions.as_deref()));
            return None;
        }
        Request::Cleanup {
            now_ms,
            limit,
            done,
        } => cleanup(state, (now, now_ms), limit, log, done),
        Request::Schedule { op, done } => schedule(state, (op, now), log, done),
        Request::Read { read, done } => {
            let tally = state.tally(&read, now);
            Finish::boxed(move |durable| done(durable.map(|()| tally)))
        }
        Request::GovernanceList { command, done } => {
            let listed = state.governance_select(&command, now);
            Finish::boxed(move |durable| done(durable.map(|()| listed)))
        }
        Request::User { change, done } => user(state, change, log, done),
        Request::Complete { items, done } => {
            Finish::Outcomes(done, complete(state, now, items, log))
        }
        Request::CompletePacked { data, items, done } => {
            Finish::Outcomes(done, complete_packed(state, now, &data, items, log))
        }
        Request::CompleteAndClaimPacked(req) => complete_and_claim_packed(state, now, *req, log),
        Request::MutatePacked(req) => {
            let (done, outcomes) = mutate_packed(state, now, *req, log);
            Finish::Outcomes(done, outcomes)
        }
        request @ (Request::Flow { .. }
        | Request::Policy { .. }
        | Request::Raise { .. }
        | Request::RunSteps { .. }
        | Request::ValueRead { .. }
        | Request::CreateBatch { .. }
        | Request::FlowBatch { .. }
        | Request::GetEncoded { .. }
        | Request::HistoryEncoded { .. }
        | Request::QueryEncoded { .. }
        | Request::Limit(_)
        | Request::VerifyCold { .. }) => {
            return handle_extended(state, now, request, (log, renew));
        }
        request @ (Request::Replay { .. }
        | Request::Live { .. }
        | Request::Quiet { .. }
        | Request::Policies { .. }
        | Request::Export { .. }
        | Request::Install { .. }
        | Request::OldestDue { .. }
        | Request::ForgetParts) => {
            role_change(state, now, request);
            return None;
        }
    };
    Some(finish)
}
