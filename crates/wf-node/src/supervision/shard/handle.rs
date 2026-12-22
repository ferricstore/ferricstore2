//! Applying one shard request (ADR-011, ADR-014): each decides its change
//! on the shard state, adds it to the round's log, and returns what to call
//! once the round is durable.

mod packed;
mod role;

use std::sync::Arc;

use wf_application::commands::flow::cleanup::Cleaned;
use wf_application::commands::flow::governance::{Command as GovernanceCommand, Listed};
use wf_application::commands::flow::info::{Read, Tally};
use wf_application::commands::queue::{CompleteFlow, NewFlow, Partition, ServiceError};

use super::super::completer::{Finish, ShardOutcomes};
use super::command::{Logged, RoundLog};
use super::state::{self, Captured, ShardState};
use super::{Done, LimitOp, RenewFirst, Request};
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

/// A claim, governed or not; its Flows are answered once durable.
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
            Some(Finish::Claim(done, taken.claimed))
        }
        Request::ClaimPacked {
            request,
            limit,
            partitions,
            credits,
            done,
        } => Some(Finish::ClaimPacked(
            done,
            state.claim_packed(
                now,
                &request,
                (limit, credits.as_deref()),
                partitions.as_deref(),
                log,
            ),
        )),
        _ => None,
    }
}

/// This shard's part of a count or discovery read, once durable.
fn tally(state: &ShardState, now: u64, read: &Read, done: Done<Tally>) -> Finish {
    let tally = state.tally(read, now);
    Finish::boxed(move |durable| done(durable.map(|()| tally)))
}

/// This shard's part of a governance listing, answered once the round's
/// writes are durable, as a count read is.
fn governance_list(
    state: &mut ShardState,
    now: u64,
    command: &GovernanceCommand,
    done: Done<Listed>,
) -> Finish {
    let listed = state.governance_select(command, now);
    Finish::boxed(move |durable| done(durable.map(|()| listed)))
}

/// A snapshot's capture: the shard's image, handed over once its marker is
/// durable, so stubs name durable images only (ADR-016).
fn capture(
    state: &mut ShardState,
    (index, now): (u16, u64),
    (snapshot, oldest): ((u64, Option<u64>), u64),
    log: &mut RoundLog,
    done: Done<Captured>,
) -> Finish {
    let image = state.image(now, snapshot, oldest);
    log.push(Logged::Marker {
        snapshot: snapshot.0,
        shard: index,
    });
    Finish::boxed(move |durable| {
        done(durable.and_then(|()| image.ok_or(ServiceError::Unavailable)));
    })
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
            let result = state.execute_into(now, *command, partition, log);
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
            max_bytes,
            done,
        } => {
            let values = state.read_values(now, refs, max_bytes);
            Finish::boxed(move |durable| done(durable.map(|()| values)))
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
            include,
            partition,
            done,
        } => {
            let result = state.get_flow_encoded(now, &id, &include, &partition);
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
        Request::Limit(op) => match op {
            LimitOp::Spend { command, done } => {
                let result = state.limit_spend_fast_into(now, &command, log);
                Finish::boxed(move |durable| done(durable.and(result)))
            }
            LimitOp::Lease { command, done } => {
                let result = state.limit_lease_fast_into(now, &command, log);
                Finish::boxed(move |durable| done(durable.and(result)))
            }
            LimitOp::ReleaseBatch {
                scope,
                batches,
                done,
            } => {
                let result = state.limit_release_batch_into(&scope, &batches, log);
                Finish::boxed(move |durable| done(durable.and(result)))
            }
        },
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
        Request::Capture {
            snapshot,
            oldest,
            done,
        } => capture(state, (index, now), (snapshot, oldest), log, done),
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
        Request::Read { read, done } => tally(state, now, &read, done),
        Request::GovernanceList { command, done } => governance_list(state, now, &command, done),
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
        | Request::Limit(_)) => {
            return handle_extended(state, now, request, (log, renew));
        }
        request @ (Request::Replay { .. }
        | Request::Live { .. }
        | Request::Quiet { .. }
        | Request::Policies { .. }
        | Request::Export { .. }
        | Request::Install { .. }
        | Request::ForgetParts) => {
            role_change(state, now, request);
            return None;
        }
    };
    Some(finish)
}
