//! Applying one shard request (ADR-011, ADR-014): each decides its change
//! on the shard state, adds it to the round's log, and returns what to call
//! once the round is durable.

use std::sync::Arc;

use wf_application::commands::flow::cleanup::Cleaned;
use wf_application::commands::flow::governance::{Command as GovernanceCommand, Listed};
use wf_application::commands::flow::info::{Read, Tally};
use wf_application::commands::queue::{
    CompleteFlow, ItemOutcome, NewFlow, PackedCompleteItem, PackedCreateItem, Partition,
    ServiceError,
};

use wf_domain::workflow::Outcome;

use super::super::completer::Finish;
use super::command::{Logged, RoundLog};
use super::state::{self, Captured, ShardState};
use super::{Done, RenewFirst, Request};

/// Completes fast-path Flows; outcomes keep their positions.
fn complete(
    state: &mut ShardState,
    now: u64,
    items: Vec<(usize, CompleteFlow, Partition)>,
    log: &mut RoundLog,
) -> Vec<(usize, ItemOutcome)> {
    items
        .into_iter()
        .map(|(position, completion, partition)| {
            let outcome = state.complete_into(now, completion, &partition, log);
            (position, outcome)
        })
        .collect()
}

/// Completes fast-path Flows directly from a shared packed byte slab.
fn complete_packed(
    state: &mut ShardState,
    now: u64,
    data: &[u8],
    items: Vec<(usize, PackedCompleteItem, Partition)>,
    log: &mut RoundLog,
) -> Vec<(usize, ItemOutcome)> {
    items
        .into_iter()
        .map(|(position, item, partition)| {
            let outcome = state.complete_packed_into(now, data, &item, &partition, log);
            (position, outcome)
        })
        .collect()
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

/// Creates fast-path Flows of one shape; outcomes keep their positions.
fn create(
    state: &mut ShardState,
    now: u64,
    shape: (&[u8], &[u8], Option<u64>, u8),
    items: Vec<(usize, NewFlow, Partition)>,
    log: &mut RoundLog,
) -> Vec<(usize, ItemOutcome)> {
    items
        .into_iter()
        .map(|(position, flow, partition)| {
            let outcome = state.create_into(now, shape, flow, partition, log);
            (position, outcome)
        })
        .collect()
}

/// Creates fast-path Flows directly from a shared packed byte slab.
fn create_packed(
    state: &mut ShardState,
    now: u64,
    data: &[u8],
    shape: (&[u8], &[u8], Option<u64>, u8),
    items: Vec<(usize, PackedCreateItem, Partition)>,
    log: &mut RoundLog,
) -> Vec<(usize, ItemOutcome)> {
    items
        .into_iter()
        .map(|(position, item, partition)| {
            let outcome = state.create_packed_into(now, data, shape, &item, partition, log);
            (position, outcome)
        })
        .collect()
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
    let Request::Claim {
        request,
        limit,
        partitions,
        credits,
        done,
    } = request
    else {
        return None;
    };
    let taken = state.claim(
        now,
        &request,
        (limit, credits.as_deref()),
        partitions.as_deref(),
    );
    log.extend(taken.logged);
    Some(Finish::Claim(done, taken.claimed))
}

/// This shard's part of a count or discovery read, once durable.
fn tally(state: &ShardState, now: u64, read: &Read, done: Done<Tally>) -> Finish {
    let tally = state.tally(read, now);
    Finish::boxed(move |durable| done(durable.map(|()| tally)))
}

/// This shard's part of a governance listing, answered once the round's
/// writes are durable, as a count read is.
fn governance_list(
    state: &ShardState,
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
    snapshot: (u64, Option<u64>),
    log: &mut RoundLog,
    done: Done<Captured>,
) -> Finish {
    let image = state.image(now, snapshot);
    log.push(Logged::Marker {
        snapshot: snapshot.0,
        shard: index,
    });
    Finish::boxed(move |durable| {
        done(durable.and_then(|()| image.ok_or(ServiceError::Unavailable)));
    })
}

/// A replicated group's requests (ADR-018), answered at once: a follower's
/// replay of committed changes, promotion and demotion, the policies to
/// promote with, and a snapshot's export and installation.
fn role_change(state: &mut ShardState, now: u64, request: Request) {
    match request {
        Request::Replay { changes, done } => {
            let applied = changes
                .iter()
                .all(|change| state.apply(change) == Ok(Outcome::Changed));
            done(if applied {
                Ok(())
            } else {
                Err(ServiceError::Unavailable)
            });
        }
        Request::Live { policies, done } => {
            for installed in policies {
                state.install_policy(installed);
            }
            state.go_live();
            state.lead();
            done(Ok(()));
        }
        Request::Quiet { done } => {
            state.go_quiet();
            done(Ok(()));
        }
        Request::Policies { done } => done(Ok(state.policies().cloned().collect())),
        Request::Export { blocks, done } => {
            let sent = state.export_to(now, &mut |item| blocks.send(item).is_ok());
            // Dropped first: the writer stops reading on it before the answer.
            drop(blocks);
            done(sent.ok_or(ServiceError::Unavailable));
        }
        Request::Install { blocks, done } => {
            let installed = state.install_from(&mut || blocks.recv().ok());
            done(installed.ok_or(ServiceError::Unavailable));
        }
        other => other.fail(ServiceError::Unavailable),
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
            let (result, change) = state.execute(now, *command, partition);
            log.extend(change);
            Finish::Flow(done, result)
        }
        Request::Policy { command, done } => {
            let (result, change) = state.policy_command(command);
            log.extend(change);
            Finish::boxed(move |durable| done(durable.and(result)))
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
            let (replies, changes) = state.create_batch(now, items, unit);
            log.extend(changes);
            Finish::boxed(move |durable| done(durable.map(|()| replies)))
        }
        Request::FlowBatch { items, unit, done } => {
            let (replies, changes) = state.mutate_batch(now, items, unit);
            log.extend(changes);
            Finish::boxed(move |durable| done(durable.map(|()| replies)))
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
        Request::Capture { snapshot, done } => capture(state, (index, now), snapshot, log, done),
        Request::Create {
            flow_type,
            state: initial,
            run_at_ms,
            priority,
            items,
            done,
        } => {
            let shape = (&*flow_type, &*initial, run_at_ms, priority);
            let outcomes = create(state, now, shape, items, log);
            Finish::Outcomes(done, outcomes)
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
            let outcomes = create_packed(state, now, &data, shape, items, log);
            Finish::Outcomes(done, outcomes)
        }
        request @ Request::Claim { .. } => claim(state, now, request, log)?,
        Request::ClaimPacked {
            request,
            limit,
            partitions,
            done,
        } => {
            let claimed = state.claim_packed(now, &request, limit, partitions.as_deref(), log);
            Finish::ClaimPacked(done, claimed)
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
            let outcomes = complete(state, now, items, log);
            Finish::Outcomes(done, outcomes)
        }
        Request::CompletePacked { data, items, done } => {
            let outcomes = complete_packed(state, now, &data, items, log);
            Finish::Outcomes(done, outcomes)
        }
        request @ (Request::Flow { .. }
        | Request::Policy { .. }
        | Request::RunSteps { .. }
        | Request::ValueRead { .. }
        | Request::CreateBatch { .. }
        | Request::FlowBatch { .. }) => return handle_extended(state, now, request, (log, renew)),
        request @ (Request::Replay { .. }
        | Request::Live { .. }
        | Request::Quiet { .. }
        | Request::Policies { .. }
        | Request::Export { .. }
        | Request::Install { .. }) => {
            role_change(state, now, request);
            return None;
        }
    };
    Some(finish)
}
