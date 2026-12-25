//! Compact `FLOW.COMPLETE_MANY`. A batch that decides each Flow on its own takes the
//! packed fast path. One in a named partition that is not independent is all or
//! nothing (ADR-014), which only the generic command does.

use wf_application::authorization::keys;
use wf_application::commands::queue::BatchOp;

use crate::frame::Header;
use crate::request::{self, DirectCompleteMany};

use super::connection::ReplyTo;
use super::dispatch::{Context, Negotiated, refuse};
use super::generic;
use super::translate::batch_reply_fast;

/// Prepares the batch as a [`BatchOp`]. A batch that is all or nothing goes to
/// the generic command, after `ops` to keep the request order; errors are
/// answered directly.
pub(super) fn prepare_batch(
    context: &Context,
    negotiated: Negotiated,
    header: &Header,
    body: &[u8],
    reply: ReplyTo,
    ops: &mut Vec<BatchOp>,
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
    if !independent && completions.partition.is_some() {
        if !ops.is_empty() {
            context.service.dispatch_batch(ops);
        }
        generic::flow(
            context,
            negotiated,
            "FLOW.COMPLETE_MANY",
            header.flags,
            body,
            reply,
        );
        return None;
    }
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

/// Runs a batch that came on its own.
pub(super) fn handle(
    context: &Context,
    negotiated: Negotiated,
    header: &Header,
    body: &[u8],
    reply: ReplyTo,
) {
    if let Some(BatchOp::CompletePacked { completions, reply }) =
        prepare_batch(context, negotiated, header, body, reply, &mut Vec::new())
    {
        context
            .service
            .complete_many_packed_fast(completions, reply);
    }
}
