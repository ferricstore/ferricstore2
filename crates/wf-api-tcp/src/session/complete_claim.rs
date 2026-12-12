//! Session dispatch and reply encoding for `FLOW.COMPLETE_AND_CLAIM` (0x025C,
//! ADR-036).

use wf_application::authorization::keys;
use wf_application::commands::queue::{BatchOp, CompleteAndClaimOutcome, ServiceError};

use crate::frame::{FLAG_CUSTOM_PAYLOAD, Header};
use crate::request::{self, ClaimShape, DirectCompleteAndClaim};
use crate::response;

use super::connection::ReplyTo;
use super::dispatch::{Context, refuse};
use super::{generic, translate};

fn send_reply(
    reply: ReplyTo,
    result: Result<CompleteAndClaimOutcome, ServiceError>,
    shape: ClaimShape,
) {
    let outcome = match result {
        Ok(outcome) => outcome,
        Err(error) => return generic::failed(reply, &error),
    };
    let claimed_cap = match &outcome.claimed {
        Ok(flows) => flows
            .data
            .len()
            .saturating_add(flows.items.len().saturating_mul(28)),
        Err(_) => 64,
    };
    let cap = claimed_cap.saturating_add(32);
    reply.send_with_cap(FLAG_CUSTOM_PAYLOAD, cap, |out| {
        response::compact_complete_and_claim_into(&outcome, shape, out)
    });
}

/// Checks command ACLs for both `FLOW.COMPLETE_MANY` and `FLOW.CLAIM_DUE`,
/// decodes the compact frame, verifies key rules for both halves, and returns
/// a [`BatchOp::CompleteAndClaimPacked`] ready for direct or coalesced dispatch.
pub(super) fn prepare_batch(
    context: &Context,
    header: &Header,
    body: &[u8],
    reply: ReplyTo,
) -> Option<BatchOp> {
    if let Err(refusal) = context.check("FLOW.COMPLETE_MANY") {
        generic::failed(reply, &refusal);
        return None;
    }
    if let Err(refusal) = context.check("FLOW.CLAIM_DUE") {
        generic::failed(reply, &refusal);
        return None;
    }
    let DirectCompleteAndClaim { complete, claim } =
        match request::complete_and_claim_direct(header.flags, body) {
            Ok(parsed) => parsed,
            Err(error) => {
                refuse(reply, error.message());
                return None;
            }
        };
    let (claim_request, shape) = match translate::build_claim_request(context, claim) {
        Ok(built) => built,
        Err(message) => {
            refuse(reply, &message);
            return None;
        }
    };
    if let Err(refusal) = context.check_keys_visit("FLOW.COMPLETE_MANY", |emit| {
        keys::visit_completed_packed(&complete.completions, emit)
    }) {
        generic::failed(reply, &refusal);
        return None;
    }
    if let Err(refusal) = context.check_keys_visit("FLOW.CLAIM_DUE", |emit| {
        keys::visit_claimed(&claim_request, emit)
    }) {
        generic::failed(reply, &refusal);
        return None;
    }
    Some(BatchOp::CompleteAndClaimPacked {
        completions: complete.completions,
        claim: Box::new(claim_request),
        reply: Box::new(move |result| send_reply(reply, result, shape)),
    })
}

/// Executes a standalone compact `FLOW.COMPLETE_AND_CLAIM` frame.
pub(super) fn handle(context: &Context, header: &Header, body: &[u8], reply: ReplyTo) {
    if let Some(BatchOp::CompleteAndClaimPacked {
        completions,
        claim,
        reply,
    }) = prepare_batch(context, header, body, reply)
    {
        context
            .service
            .complete_and_claim_packed(completions, *claim, reply);
    }
}
