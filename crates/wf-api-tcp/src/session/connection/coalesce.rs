//! Coalesced dispatch of consecutive buffered pipelined frames (`CreateMany`,
//! `CompleteMany`, `CompleteAndClaim`, compact `MutateMany`, plain `FLOW.GET`,
//! plain `FLOW.QUERY`, and plain typed-map `Flow` commands) so each touched
//! shard locks its inbox and unparks once per buffered burst.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use tokio::sync::mpsc::UnboundedSender;
use wf_application::commands::flow::get::GetFlow;
use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::{EncodedGetReply, EncodedQueryReply, FlowCommand, Term};
use wf_application::commands::queue::{BatchOp, Reply};

use crate::frame::Header;

use super::super::budget::ConnBudget;
use super::super::dispatch::{self, Context, Negotiated};
use super::super::generic;
use super::reader::{BodyRef, FrameBuf};
use super::{
    MAX_COALESCED_FLOWS, MAX_COALESCED_FRAMES, MAX_COALESCED_GETS, Orders, Outgoing, ReplyTo,
    dispatch_frame, session_allows,
};

type Frame = (Header, BodyRef, ReplyTo);
type Pipe<'a> = (
    &'a Arc<ConnBudget>,
    &'a UnboundedSender<Outgoing>,
    &'a mut Orders,
);

fn peek_next_header(frames: &FrameBuf, body: &BodyRef) -> Option<Header> {
    frames
        .peek_complete_after(body)
        .and_then(Result::ok)
        .map(|(header, _)| header)
}

/// Dispatches `first` together with any immediately following compatible
/// frames already sitting in `frames`, returning `None` if dispatched or
/// `Some(first)` if no matching follower is buffered and single-frame dispatch
/// should run.
pub(super) fn try_dispatch_coalesced(
    context: &mut Context,
    negotiated: &mut Negotiated,
    frames: &mut FrameBuf,
    pipe: Pipe<'_>,
    first: Frame,
    ops: &mut Vec<BatchOp>,
) -> Option<Frame> {
    let Some(next) = peek_next_header(frames, &first.1) else {
        return Some(first);
    };
    if dispatch::is_batchable_write(&first.0) && dispatch::is_batchable_write(&next) {
        dispatch_coalesced_burst(context, *negotiated, frames, pipe, first, ops);
        return None;
    }
    if generic::is_coalesceable_get(&first.0) && generic::is_coalesceable_get(&next) {
        dispatch_coalesced_gets(context, negotiated, frames, pipe, first);
        return None;
    }
    if generic::is_coalesceable_query(&first.0) && generic::is_coalesceable_query(&next) {
        dispatch_coalesced_queries(context, negotiated, frames, pipe, first);
        return None;
    }
    if let (Some(name), Some(_)) = (
        generic::coalesceable_flow_name(&first.0),
        generic::coalesceable_flow_name(&next),
    ) {
        dispatch_coalesced_flows(context, frames, pipe, first, name);
        return None;
    }
    Some(first)
}

/// Coalesces consecutive buffered compact write batches (`CreateMany` /
/// `CompleteMany` / `CompleteAndClaim` / compact `MutateMany`) into one
/// `dispatch_batch` call so each touched shard is unparked once across the
/// whole buffered burst.
fn dispatch_coalesced_burst(
    context: &mut Context,
    negotiated: Negotiated,
    frames: &mut FrameBuf,
    (budget, outgoing, orders): Pipe<'_>,
    first: Frame,
    ops: &mut Vec<BatchOp>,
) {
    if ops.capacity() == 0 {
        ops.reserve(MAX_COALESCED_FRAMES);
    }
    let (header, body_ref, reply) = first;
    dispatch::push_batchable(
        context,
        negotiated,
        &header,
        frames.body_slice(&body_ref),
        reply,
        ops,
    );
    frames.release_body(body_ref);
    let mut taken = 1_usize;
    while taken < MAX_COALESCED_FRAMES && !budget.is_closing() {
        let Some(Ok((next_header, length))) = frames.peek_complete_buffered() else {
            break;
        };
        if !dispatch::is_batchable_write(&next_header) || !session_allows(context, length) {
            break;
        }
        let Some(permits) = budget.try_admit(length) else {
            break;
        };
        let next_body = frames.take_complete_buffered(length);
        let next_reply = ReplyTo {
            outgoing: outgoing.clone(),
            header: next_header,
            order: orders.next(next_header.lane),
            permits,
        };
        dispatch::push_batchable(
            context,
            negotiated,
            &next_header,
            frames.body_slice(&next_body),
            next_reply,
            ops,
        );
        frames.release_body(next_body);
        taken = taken.saturating_add(1);
    }
    if !ops.is_empty() {
        context.service.dispatch_batch(ops);
    }
}

/// Coalesces consecutive buffered plain `FLOW.GET` frames into one
/// `get_encoded_batch` call so each touched shard wakes once across the burst.
fn dispatch_coalesced_gets(
    context: &mut Context,
    negotiated: &mut Negotiated,
    frames: &mut FrameBuf,
    (budget, outgoing, orders): Pipe<'_>,
    first: Frame,
) {
    let (header, body_ref, reply) = first;
    let first_item = match generic::try_prepare_fast_get(
        context,
        *negotiated,
        frames.body_slice(&body_ref),
        reply,
    ) {
        Ok(item) => {
            frames.release_body(body_ref);
            item
        }
        Err(reply) => {
            let _ = dispatch_frame(
                context,
                negotiated,
                frames,
                (outgoing, budget),
                (&header, body_ref, reply),
            );
            return;
        }
    };
    let mut batch: Vec<(GetFlow, EncodedGetReply)> = Vec::with_capacity(MAX_COALESCED_GETS);
    batch.push(first_item);
    while batch.len() < MAX_COALESCED_GETS && !budget.is_closing() {
        let Some(Ok((next_header, length))) = frames.peek_complete_buffered() else {
            break;
        };
        if !generic::is_coalesceable_get(&next_header) || !session_allows(context, length) {
            break;
        }
        let Some(permits) = budget.try_admit(length) else {
            break;
        };
        let next_body = frames.take_complete_buffered(length);
        let next_reply = ReplyTo {
            outgoing: outgoing.clone(),
            header: next_header,
            order: orders.next(next_header.lane),
            permits,
        };
        match generic::try_prepare_fast_get(
            context,
            *negotiated,
            frames.body_slice(&next_body),
            next_reply,
        ) {
            Ok(item) => {
                frames.release_body(next_body);
                batch.push(item);
            }
            Err(next_reply) => {
                context
                    .service
                    .get_encoded_batch(std::mem::take(&mut batch));
                let _ = dispatch_frame(
                    context,
                    negotiated,
                    frames,
                    (outgoing, budget),
                    (&next_header, next_body, next_reply),
                );
                return;
            }
        }
    }
    if !batch.is_empty() {
        context.service.get_encoded_batch(batch);
    }
}

/// Coalesces consecutive buffered plain `FLOW.QUERY` frames into one
/// `query_encoded_batch` call so each touched shard wakes once across the burst.
fn dispatch_coalesced_queries(
    context: &mut Context,
    negotiated: &mut Negotiated,
    frames: &mut FrameBuf,
    (budget, outgoing, orders): Pipe<'_>,
    first: Frame,
) {
    let (header, body_ref, reply) = first;
    let first_item = match generic::try_prepare_fast_query(
        context,
        *negotiated,
        frames.body_slice(&body_ref),
        reply,
    ) {
        Ok(item) => {
            frames.release_body(body_ref);
            item
        }
        Err(reply) => {
            let _ = dispatch_frame(
                context,
                negotiated,
                frames,
                (outgoing, budget),
                (&header, body_ref, reply),
            );
            return;
        }
    };
    let mut batch: Vec<(Box<Query>, bool, EncodedQueryReply)> =
        Vec::with_capacity(MAX_COALESCED_GETS);
    batch.push(first_item);
    while batch.len() < MAX_COALESCED_GETS && !budget.is_closing() {
        let Some(Ok((next_header, length))) = frames.peek_complete_buffered() else {
            break;
        };
        if !generic::is_coalesceable_query(&next_header) || !session_allows(context, length) {
            break;
        }
        let Some(permits) = budget.try_admit(length) else {
            break;
        };
        let next_body = frames.take_complete_buffered(length);
        let next_reply = ReplyTo {
            outgoing: outgoing.clone(),
            header: next_header,
            order: orders.next(next_header.lane),
            permits,
        };
        match generic::try_prepare_fast_query(
            context,
            *negotiated,
            frames.body_slice(&next_body),
            next_reply,
        ) {
            Ok(item) => {
                frames.release_body(next_body);
                batch.push(item);
            }
            Err(next_reply) => {
                context
                    .service
                    .query_encoded_batch(std::mem::take(&mut batch));
                let _ = dispatch_frame(
                    context,
                    negotiated,
                    frames,
                    (outgoing, budget),
                    (&next_header, next_body, next_reply),
                );
                return;
            }
        }
    }
    if !batch.is_empty() {
        context.service.query_encoded_batch(batch);
    }
}

/// Coalesces consecutive buffered plain typed-map `Flow` frames into one
/// `execute_batch` call so same-shard items share one `ShardInbox` lock and
/// one deferred wake.
fn dispatch_coalesced_flows(
    context: &mut Context,
    frames: &mut FrameBuf,
    (budget, outgoing, orders): Pipe<'_>,
    first: Frame,
    first_name: &'static str,
) {
    let mut batch: Vec<(FlowCommand, Reply<Term>)> = Vec::with_capacity(MAX_COALESCED_FLOWS);
    let (_, body_ref, reply) = first;
    if let Some(item) =
        generic::prepare_coalesceable_flow(context, first_name, frames.body_slice(&body_ref), reply)
    {
        batch.push(item);
    }
    frames.release_body(body_ref);
    let mut taken = 1_usize;
    while taken < MAX_COALESCED_FLOWS && !budget.is_closing() {
        let Some(Ok((next_header, length))) = frames.peek_complete_buffered() else {
            break;
        };
        let Some(next_name) = generic::coalesceable_flow_name(&next_header) else {
            break;
        };
        if !session_allows(context, length) {
            break;
        }
        let Some(permits) = budget.try_admit(length) else {
            break;
        };
        let next_body = frames.take_complete_buffered(length);
        let next_reply = ReplyTo {
            outgoing: outgoing.clone(),
            header: next_header,
            order: orders.next(next_header.lane),
            permits,
        };
        if let Some(item) = generic::prepare_coalesceable_flow(
            context,
            next_name,
            frames.body_slice(&next_body),
            next_reply,
        ) {
            batch.push(item);
        }
        frames.release_body(next_body);
        taken = taken.saturating_add(1);
    }
    if !batch.is_empty() {
        context.service.execute_batch(batch);
    }
}
