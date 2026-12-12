//! Translates queue requests to the service and its results to replies.
//!
//! Batch replies follow the Elixir server: when every item succeeded, a
//! single `OK` if the client asked for it (or the completion batch was not
//! independent), otherwise a list of `OK`, compact when negotiated; when any
//! item failed, a list of `ok` or `[error, message]` per item. Options the
//! service does not implement are refused by name.

use wf_application::authorization::keys;
use wf_application::commands::flow::{self, FlowCommand, claim};
use wf_application::commands::queue::{
    BatchOp, BatchOutcomes, ClaimFlows, ClaimGovernance, CreateFlows, ItemOutcome, NewFlow,
    PackedClaimedFlows, ServiceError,
};

use crate::frame::{FLAG_CUSTOM_PAYLOAD, Header};
use crate::request::{self, ClaimShape, DirectCompleteMany, DirectCreateMany, Partitions};
use crate::response;

use super::connection::ReplyTo;
use super::dispatch::{Context, Negotiated, refuse};
use super::generic;

/// Most Flows one claim may return, as the handshake declares.
const MAX_CLAIM: usize = 10_000;
/// Longest blocking claim, as in Elixir.
const MAX_BLOCK_MS: u64 = 0xFFFF_FFFF;

fn priority(value: i64) -> Result<u8, String> {
    u8::try_from(value)
        .ok()
        .filter(|priority| *priority <= 2)
        .ok_or_else(|| "ERR flow priority must be 0, 1 or 2".to_owned())
}

fn millis(value: i64, field: &str) -> Result<u64, String> {
    u64::try_from(value).map_err(|_| format!("ERR flow {field} must not be negative"))
}

fn send_all_ok(reply: ReplyTo, count: usize, single_ok: bool, compact: bool) {
    if single_ok {
        reply.send_with_cap(0, 9, |out| response::ok_text_into(b"OK", out));
    } else if compact {
        reply.send_with_cap(FLAG_CUSTOM_PAYLOAD, 7, |out| {
            response::compact_ok_list_into(count, out)
        });
    } else {
        reply.send_with_cap(0, count.saturating_mul(7).saturating_add(7), |out| {
            response::ok_text_list_into(count, out)
        });
    }
}

fn send_outcomes(reply: ReplyTo, outcomes: &[ItemOutcome]) {
    reply.send_with_cap(
        0,
        outcomes.len().saturating_mul(16).saturating_add(7),
        |out| response::queue_outcomes_into(outcomes, out),
    );
}

fn batch_reply(
    reply: ReplyTo,
    result: Result<Vec<ItemOutcome>, ServiceError>,
    single_ok: bool,
    compact: bool,
) {
    match result {
        Ok(outcomes) if outcomes.iter().all(Result::is_ok) => {
            send_all_ok(reply, outcomes.len(), single_ok, compact);
        }
        Ok(outcomes) => send_outcomes(reply, &outcomes),
        Err(error) => generic::failed(reply, &error),
    }
}

pub(super) fn batch_reply_fast(
    reply: ReplyTo,
    result: Result<BatchOutcomes, ServiceError>,
    single_ok: bool,
    compact: bool,
) {
    match result {
        Ok(BatchOutcomes::AllOk(count)) => send_all_ok(reply, count, single_ok, compact),
        Ok(BatchOutcomes::Items(outcomes)) => send_outcomes(reply, &outcomes),
        Err(error) => generic::failed(reply, &error),
    }
}

pub(super) fn create_many(
    context: &Context,
    negotiated: Negotiated,
    header: &Header,
    body: &[u8],
    reply: ReplyTo,
) {
    if request::is_compact(header.flags) {
        return compact_create_many(context, negotiated, body, reply);
    }
    // The queue fast path takes independent batches of `[id, partition,
    // payload]` items; any other batch is the generic command (audit gap G2).
    let parsed = match request::create_many(body) {
        Ok(parsed) if parsed.independent => parsed,
        _ => {
            return generic::flow(
                context,
                negotiated,
                "FLOW.CREATE_MANY",
                header.flags,
                body,
                reply,
            );
        }
    };
    let shape = priority(parsed.priority).and_then(|priority| {
        Ok((
            priority,
            parsed
                .run_at_ms
                .map(|at| millis(at, "run_at_ms"))
                .transpose()?,
        ))
    });
    let (priority, run_at_ms) = match shape {
        Ok(shape) => shape,
        Err(message) => return refuse(reply, &message),
    };
    let shared_partition = parsed.partition_key;
    let flows = parsed
        .items
        .into_iter()
        .map(|item| NewFlow {
            id: item.id,
            partition: item.partition_key.or_else(|| shared_partition.clone()),
            payload: item.payload,
        })
        .collect();
    let request = CreateFlows {
        flow_type: parsed.flow_type,
        state: parsed.state,
        run_at_ms,
        priority,
        flows,
    };
    submit_create_many(
        context,
        request,
        parsed.ok_on_success,
        negotiated.ok_list(),
        reply,
    );
}

fn compact_create_many(context: &Context, negotiated: Negotiated, body: &[u8], reply: ReplyTo) {
    let mut ops = Vec::new();
    if let Some(BatchOp::CreatePacked { request, reply }) =
        prepare_create_many_batch(context, negotiated, body, reply, &mut ops)
    {
        context.service.create_many_packed_fast(request, reply);
    }
}

fn submit_create_many(
    context: &Context,
    request: CreateFlows,
    single_ok: bool,
    compact_ok: bool,
    reply: ReplyTo,
) {
    if let Err(refusal) = context.check_keys_visit("FLOW.CREATE_MANY", |emit| {
        keys::visit_created(&request, emit)
    }) {
        return generic::failed(reply, &refusal);
    }
    context.service.create(
        request,
        Box::new(move |result| batch_reply(reply, result, single_ok, compact_ok)),
    );
}

/// Prepares a compact `FLOW.CREATE_MANY` as a [`BatchOp`] when it takes the
/// packed fast path; handles errors and non-fast-path batches directly
/// (flushing `ops` before dispatching a generic batch so order is preserved).
pub(super) fn prepare_create_many_batch(
    context: &Context,
    negotiated: Negotiated,
    body: &[u8],
    reply: ReplyTo,
    ops: &mut Vec<BatchOp>,
) -> Option<BatchOp> {
    match request::compact_create_many_direct(body, context.info.client_clock) {
        Ok(DirectCreateMany::Fast {
            request,
            ok_on_success,
        }) => {
            if let Err(refusal) = context.check_keys_visit("FLOW.CREATE_MANY", |emit| {
                keys::visit_created_packed(&request, emit)
            }) {
                generic::failed(reply, &refusal);
                return None;
            }
            let compact = negotiated.ok_list();
            Some(BatchOp::CreatePacked {
                request,
                reply: Box::new(move |result| {
                    batch_reply_fast(reply, result, ok_on_success, compact);
                }),
            })
        }
        Ok(DirectCreateMany::Generic { batch }) => {
            let batch = match flow::create_many::from_compact(batch) {
                Ok(batch) => batch,
                Err(error) => {
                    generic::failed(reply, &error);
                    return None;
                }
            };
            let command = FlowCommand::CreateMany(Box::new(batch));
            if let Err(refusal) = context
                .check_keys_visit("FLOW.CREATE_MANY", |emit| keys::visit_flow(&command, emit))
            {
                generic::failed(reply, &refusal);
                return None;
            }
            if !ops.is_empty() {
                context.service.dispatch_batch(ops);
            }
            context.service.execute(
                command,
                Box::new(move |result| match result {
                    Ok(term) => generic::send(reply, &term),
                    Err(error) => generic::failed(reply, &error),
                }),
            );
            None
        }
        Err(error) => {
            refuse(reply, error.message());
            None
        }
    }
}

fn claim_reply(
    reply: ReplyTo,
    result: Result<PackedClaimedFlows, ServiceError>,
    shape: ClaimShape,
    compact: bool,
) {
    let flows = match result {
        Ok(flows) => flows,
        Err(error) => return generic::failed(reply, &error),
    };
    let item_bytes = if compact { 28 } else { 38 };
    let cap = flows
        .data
        .len()
        .saturating_add(flows.items.len().saturating_mul(item_bytes))
        .saturating_add(16);
    let flags = if compact { FLAG_CUSTOM_PAYLOAD } else { 0 };
    reply.send_with_cap(flags, cap, |out| {
        if compact {
            response::compact_claim_packed_into(&flows, shape, out)
        } else {
            response::typed_claim_packed_into(&flows, shape, out)
        }
    });
}

pub(super) fn build_claim_request(
    context: &Context,
    parsed: request::ClaimDue,
) -> Result<(ClaimFlows, ClaimShape), String> {
    let ratio = u8::try_from(parsed.reclaim_ratio)
        .ok()
        .filter(|ratio| *ratio <= 100)
        .ok_or_else(|| "ERR flow reclaim_ratio must be an integer between 0 and 100".to_owned())?;
    let block_ms = parsed
        .block_ms
        .map(|ms| {
            u64::try_from(ms)
                .ok()
                .filter(|ms| *ms <= MAX_BLOCK_MS)
                .ok_or(())
        })
        .transpose()
        .map_err(|()| "ERR flow block_ms exceeds maximum 4294967295".to_owned())?;
    let limit = usize::try_from(parsed.limit)
        .ok()
        .filter(|limit| (1..=MAX_CLAIM).contains(limit));
    let lease_ms = u64::try_from(parsed.lease_ms)
        .ok()
        .filter(|lease| *lease > 0);
    let priority = parsed.priority.map(priority).transpose();
    let (Some(limit), Some(lease_ms), Ok(priority)) = (limit, lease_ms, priority) else {
        return Err(
            "ERR FLOW.CLAIM_DUE needs a limit of 1 to 10000, a positive lease_ms and a priority of 0 to 2"
                .to_owned(),
        );
    };
    let (partitions, any_partition) = match parsed.partitions {
        Partitions::Any => (None, false),
        Partitions::One(partition) => claim::scope_owned(partition),
        Partitions::Many(partitions) => (Some(partitions), false),
    };
    let request = ClaimFlows {
        flow_type: parsed.flow_type,
        states: parsed.state.into_iter().collect(),
        worker: parsed.worker,
        lease_ms,
        limit,
        priority,
        partitions,
        any_partition,
        reclaim: parsed.reclaim_expired.then_some(ratio),
        block_ms,
        cancellation: block_ms.map(|_| context.closed.clone()),
        now_ms: None,
        records: None,
        governance: ClaimGovernance::default(),
    };
    Ok((request, parsed.shape))
}

pub(super) fn claim_due(
    context: &Context,
    negotiated: Negotiated,
    header: &Header,
    body: &[u8],
    reply: ReplyTo,
) {
    let parsed = match request::claim_due(header.flags, body) {
        Ok(parsed) => parsed,
        Err(error) => return refuse(reply, error.message()),
    };
    let (request, shape) = match build_claim_request(context, parsed) {
        Ok(built) => built,
        Err(message) => return refuse(reply, &message),
    };
    if let Err(refusal) =
        context.check_keys_visit("FLOW.CLAIM_DUE", |emit| keys::visit_claimed(&request, emit))
    {
        return generic::failed(reply, &refusal);
    }
    let compact = negotiated.claim_jobs();
    context.service.claim_due_packed(
        request,
        Box::new(move |result| claim_reply(reply, result, shape, compact)),
    );
}

/// Prepares a compact `FLOW.COMPLETE_MANY` as a [`BatchOp`]; handles errors
/// directly.
pub(super) fn prepare_complete_many_batch(
    context: &Context,
    negotiated: Negotiated,
    header: &Header,
    body: &[u8],
    reply: ReplyTo,
) -> Option<BatchOp> {
    let DirectCompleteMany {
        independent,
        ok_on_success,
        completions,
    } = match request::complete_many_direct(header.flags, body) {
        Ok(parsed) => parsed,
        Err(error) => {
            refuse(reply, error.message());
            return None;
        }
    };
    if let Err(refusal) = context.check_keys_visit("FLOW.COMPLETE_MANY", |emit| {
        keys::visit_completed_packed(&completions, emit)
    }) {
        generic::failed(reply, &refusal);
        return None;
    }
    let single_ok = ok_on_success || !independent;
    let compact = negotiated.ok_list();
    Some(BatchOp::CompletePacked {
        completions,
        reply: Box::new(move |result| batch_reply_fast(reply, result, single_ok, compact)),
    })
}

pub(super) fn complete_many(
    context: &Context,
    negotiated: Negotiated,
    header: &Header,
    body: &[u8],
    reply: ReplyTo,
) {
    if let Some(BatchOp::CompletePacked { completions, reply }) =
        prepare_complete_many_batch(context, negotiated, header, body, reply)
    {
        context
            .service
            .complete_many_packed_fast(completions, reply);
    }
}
