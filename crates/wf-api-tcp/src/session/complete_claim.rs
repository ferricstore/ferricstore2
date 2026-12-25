//! Session dispatch and reply encoding for `FLOW.COMPLETE_AND_CLAIM` (0x025C,
//! ADR-036). Completions that go together (ADR-014) run as the general
//! `FLOW.COMPLETE_MANY`, and the claim after them.

use std::sync::Arc;

use wf_application::authorization::keys;
use wf_application::commands::flow::{self, FlowCommand, Term};
use wf_application::commands::queue::{
    BatchOp, BatchOutcomes, ClaimFlows, CompleteAndClaimOutcome, ItemOutcome, ServiceError,
};

use crate::frame::{FLAG_CUSTOM_PAYLOAD, Header};
use crate::request::{self, ClaimShape, DirectCompleteAndClaim, DirectCompleteMany, RequestError};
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
/// Completions that go together run here, after `ops` to keep the request order.
pub(super) fn prepare_batch(
    context: &Context,
    header: &Header,
    body: &[u8],
    reply: ReplyTo,
    ops: &mut Vec<BatchOp>,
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
    if !complete.independent && !complete.completions.items.is_empty() {
        if !ops.is_empty() {
            context.service.dispatch_batch(ops);
        }
        together(context, &complete, claim_request, (shape, reply));
        return None;
    }
    Some(BatchOp::CompleteAndClaimPacked {
        completions: complete.completions,
        claim: Box::new(claim_request),
        reply: Box::new(move |result| send_reply(reply, result, shape)),
    })
}

/// Completes the Flows of a batch that is not independent, then claims.
fn together(
    context: &Context,
    complete: &DirectCompleteMany,
    claim: ClaimFlows,
    (shape, reply): (ClaimShape, ReplyTo),
) {
    // The request up to where the claim begins, after its own tag.
    let body = complete.completions.data.get(1..).unwrap_or_default();
    let command = match complete_many(context, body) {
        Ok(command) => command,
        Err(refusal) => return generic::failed(reply, &refusal),
    };
    let count = complete.completions.items.len();
    let service = Arc::clone(&context.service);
    context.service.execute(
        command,
        Box::new(move |completed| {
            // Refused before it ran: neither side does.
            if let Err(
                error @ (ServiceError::Busy | ServiceError::Reroute | ServiceError::Unavailable),
            ) = completed
            {
                return generic::failed(reply, &error);
            }
            let completed = completed.map(|answer| outcomes(answer, count));
            service.claim_due_packed(
                claim,
                Box::new(move |claimed| {
                    send_reply(
                        reply,
                        Ok(CompleteAndClaimOutcome { completed, claimed }),
                        shape,
                    );
                }),
            );
        }),
    );
}

fn complete_many(context: &Context, body: &[u8]) -> Result<FlowCommand, ServiceError> {
    const NAME: &str = "FLOW.COMPLETE_MANY";
    let invalid = |error: RequestError| ServiceError::rejected(error.message().to_owned());
    let direct = request::compact_many_atomic_command(NAME, body, context.info.client_clock);
    if let Some(command) = direct.map_err(invalid)? {
        return Ok(command);
    }
    let args = request::many_options(NAME, body).map_err(invalid)?;
    flow::parse(NAME, &args)
}

/// Each Flow's outcome, of the answer `FLOW.COMPLETE_MANY` gives: `OK`, or a list
/// with an error for each that was refused.
fn outcomes(answer: Term, count: usize) -> BatchOutcomes {
    let Term::List(items) = answer else {
        return BatchOutcomes::AllOk(count);
    };
    let outcome = |item| -> ItemOutcome {
        match item {
            Term::List(refused) => match refused.into_iter().nth(1) {
                Some(Term::Bin(why)) => Err(ServiceError::rejected(
                    String::from_utf8_lossy(&why).into_owned(),
                )),
                _ => Err(ServiceError::Unavailable),
            },
            _ => Ok(()),
        }
    };
    BatchOutcomes::from_vec(items.into_iter().map(outcome).collect())
}

/// Executes a standalone compact `FLOW.COMPLETE_AND_CLAIM` frame.
pub(super) fn handle(context: &Context, header: &Header, body: &[u8], reply: ReplyTo) {
    if let Some(BatchOp::CompleteAndClaimPacked {
        completions,
        claim,
        reply,
    }) = prepare_batch(context, header, body, reply, &mut Vec::new())
    {
        context
            .service
            .complete_and_claim_packed(completions, *claim, reply);
    }
}

#[cfg(test)]
mod tests {
    use wf_application::commands::flow::many::{self, ManyMutation};
    use wf_application::commands::queue::{BatchOutcomes, ServiceError};

    use super::{Term, outcomes};

    #[test]
    fn the_answer_of_a_batch_tells_of_each_flow() -> Result<(), ServiceError> {
        let batch = ManyMutation {
            partition_key: None,
            independent: false,
            ok_on_success: false,
            items: Vec::new(),
        };
        let done = || Ok(Term::text("OK"));
        let refused = || Err(ServiceError::rejected("ERR stale flow lease".to_owned()));
        let all = many::reply(&batch, vec![done(), done()])?;
        assert_eq!(outcomes(all, 2), BatchOutcomes::AllOk(2));
        let some = many::reply(&batch, vec![done(), refused()])?;
        let each = vec![Ok(()), refused().map(|_: Term| ())];
        assert_eq!(outcomes(some, 2), BatchOutcomes::Items(each));
        Ok(())
    }
}
