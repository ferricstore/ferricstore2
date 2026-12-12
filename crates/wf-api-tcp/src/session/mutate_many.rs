//! Fast-path compact batch dispatch for `FLOW.TRANSITION_MANY`,
//! `FLOW.RETRY_MANY`, `FLOW.FAIL_MANY`, and `FLOW.CANCEL_MANY`: decodes
//! directly into [`PackedMutationBatch`] and participates in wakeup-coalesced
//! [`BatchOp`] bursts.

use wf_application::authorization::keys;
use wf_application::commands::queue::BatchOp;

use crate::request;

use super::connection::ReplyTo;
use super::dispatch::{Context, Negotiated, refuse};
use super::{generic, translate};

/// Maps compact batchable mutation opcodes (`0x0211..=0x0214`) to their
/// command names.
pub(super) const fn compact_opcode_name(opcode: u16) -> Option<&'static str> {
    Some(match opcode {
        0x0211 => "FLOW.TRANSITION_MANY",
        0x0212 => "FLOW.RETRY_MANY",
        0x0213 => "FLOW.FAIL_MANY",
        0x0214 => "FLOW.CANCEL_MANY",
        _ => return None,
    })
}

/// Prepares a compact `FLOW.{TRANSITION,RETRY,FAIL,CANCEL}_MANY` frame as a
/// [`BatchOp::MutatePacked`] when independent; flushes `ops` and falls back to
/// `generic::flow` for atomic or edge-case batches to preserve exact lane order.
pub(super) fn prepare_mutate_many_batch(
    context: &Context,
    negotiated: Negotiated,
    name: &'static str,
    flags: u8,
    body: &[u8],
    reply: ReplyTo,
    ops: &mut Vec<BatchOp>,
) -> Option<BatchOp> {
    match request::compact_many_direct(name, body, context.info.client_clock) {
        Ok(Some(direct)) => {
            if let Err(refusal) = context
                .check_keys_visit(name, |emit| keys::visit_mutated_packed(&direct.batch, emit))
            {
                generic::failed(reply, &refusal);
                return None;
            }
            let single_ok = direct.ok_on_success;
            Some(BatchOp::MutatePacked {
                batch: direct.batch,
                reply: Box::new(move |result| {
                    // Never send 0x81 compact ok-list for non-COMPLETE_MANY
                    // batches (preserves Java/SDK wire compatibility).
                    translate::batch_reply_fast(reply, result, single_ok, false);
                }),
            })
        }
        Ok(None) => {
            if !ops.is_empty() {
                context.service.dispatch_batch(ops);
            }
            generic::flow(context, negotiated, name, flags, body, reply);
            None
        }
        Err(error) => {
            refuse(reply, error.message());
            None
        }
    }
}

/// Attempts direct packed dispatch for a standalone compact mutation batch
/// outside a coalesced burst. Returns `None` if handled, or `Some(reply)` to
/// fall back to `generic::flow`.
pub(super) fn try_direct_compact(
    context: &Context,
    name: &str,
    body: &[u8],
    reply: ReplyTo,
) -> Option<ReplyTo> {
    match request::compact_many_direct(name, body, context.info.client_clock) {
        Ok(Some(direct)) => {
            if let Err(refusal) = context
                .check_keys_visit(name, |emit| keys::visit_mutated_packed(&direct.batch, emit))
            {
                generic::failed(reply, &refusal);
                return None;
            }
            let single_ok = direct.ok_on_success;
            context.service.mutate_many_packed_fast(
                direct.batch,
                Box::new(move |result| {
                    translate::batch_reply_fast(reply, result, single_ok, false);
                }),
            );
            None
        }
        Ok(None) => Some(reply),
        Err(error) => {
            refuse(reply, error.message());
            None
        }
    }
}
