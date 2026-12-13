//! Coalesced dispatch for consecutive buffered read bursts (`FLOW.GET`,
//! `FLOW.HISTORY`, and `FLOW.QUERY`) so each touched shard wakes once per burst.

use wf_application::commands::flow::get::GetFlow;
use wf_application::commands::flow::history::HistoryQuery;
use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::{EncodedGetReply, EncodedHistoryReply, EncodedQueryReply};

use super::super::super::dispatch::{Context, Negotiated};
use super::super::super::generic;
use super::super::reader::FrameBuf;
use super::super::{MAX_COALESCED_GETS, ReplyTo, dispatch_frame, session_allows};
use super::{Frame, Pipe};

/// Coalesces consecutive buffered plain `FLOW.GET` frames into one
/// `get_encoded_batch` call so each touched shard wakes once across the burst.
pub(super) fn dispatch_coalesced_gets(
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

/// Coalesces consecutive buffered plain `FLOW.HISTORY` frames into one
/// `history_encoded_batch` call so each touched shard wakes once across the
/// burst.
pub(super) fn dispatch_coalesced_histories(
    context: &mut Context,
    negotiated: &mut Negotiated,
    frames: &mut FrameBuf,
    (budget, outgoing, orders): Pipe<'_>,
    first: Frame,
) {
    let (header, body_ref, reply) = first;
    let first_item =
        match generic::try_prepare_fast_history(context, frames.body_slice(&body_ref), reply) {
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
    let mut batch: Vec<(HistoryQuery, EncodedHistoryReply)> =
        Vec::with_capacity(MAX_COALESCED_GETS);
    batch.push(first_item);
    while batch.len() < MAX_COALESCED_GETS && !budget.is_closing() {
        let Some(Ok((next_header, length))) = frames.peek_complete_buffered() else {
            break;
        };
        if !generic::is_coalesceable_history(&next_header) || !session_allows(context, length) {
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
        match generic::try_prepare_fast_history(context, frames.body_slice(&next_body), next_reply)
        {
            Ok(item) => {
                frames.release_body(next_body);
                batch.push(item);
            }
            Err(next_reply) => {
                context
                    .service
                    .history_encoded_batch(std::mem::take(&mut batch));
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
        context.service.history_encoded_batch(batch);
    }
}

/// Coalesces consecutive buffered plain `FLOW.QUERY` frames into one
/// `query_encoded_batch` call so each touched shard wakes once across the burst.
pub(super) fn dispatch_coalesced_queries(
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
