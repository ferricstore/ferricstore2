//! Frame preparation helpers for coalesced pipelined Flow commands
//! (`FLOW.GET`, `FLOW.QUERY`, and plain typed-map `Flow` frames).

use wf_application::authorization::keys;
use wf_application::commands::flow::get::GetFlow;
use wf_application::commands::flow::history::HistoryQuery;
use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::query::fql::{Mode, Source};
use wf_application::commands::flow::{
    self, EncodedGetReply, EncodedHistoryReply, EncodedQueryReply, FlowCommand, Term,
};
use wf_application::commands::queue::Reply;

use crate::frame::{FLAG_COMPRESSED, FLAG_CUSTOM_PAYLOAD, FLAG_MORE_CHUNKS, Header, Opcode};
use crate::request;

use super::super::connection::ReplyTo;
use super::super::dispatch::{Context, Negotiated, refuse};
use super::{failed, send, send_encoded_get, send_encoded_history, send_encoded_query};

/// Whether `header` is a plain typed-map `FLOW.GET` eligible for pipelined
/// wakeup coalescing.
pub(in super::super) fn is_coalesceable_get(header: &Header) -> bool {
    header.opcode == Opcode::Flow("FLOW.GET").code()
        && header.flags & (FLAG_COMPRESSED | FLAG_MORE_CHUNKS | FLAG_CUSTOM_PAYLOAD) == 0
}

/// Whether `header` is a plain typed-map `FLOW.HISTORY` eligible for pipelined
/// wakeup coalescing via `history_encoded_batch`.
pub(in super::super) fn is_coalesceable_history(header: &Header) -> bool {
    header.opcode == Opcode::Flow("FLOW.HISTORY").code()
        && header.flags & (FLAG_COMPRESSED | FLAG_MORE_CHUNKS | FLAG_CUSTOM_PAYLOAD) == 0
}

/// Whether `header` is a plain typed-map `FLOW.QUERY` eligible for pipelined
/// wakeup coalescing via `query_encoded_batch`.
pub(in super::super) fn is_coalesceable_query(header: &Header) -> bool {
    header.opcode == Opcode::Flow("FLOW.QUERY").code()
        && header.flags & (FLAG_COMPRESSED | FLAG_MORE_CHUNKS | FLAG_CUSTOM_PAYLOAD) == 0
}

/// Returns the Flow command name if `header` is a plain typed-map Flow frame
/// (other than `FLOW.GET` / `FLOW.HISTORY` / `FLOW.QUERY`) eligible for
/// coalesced `execute_batch`.
pub(in super::super) fn coalesceable_flow_name(header: &Header) -> Option<&'static str> {
    if header.flags & (FLAG_COMPRESSED | FLAG_MORE_CHUNKS | FLAG_CUSTOM_PAYLOAD) != 0 {
        return None;
    }
    match Opcode::from_code(header.opcode) {
        Some(Opcode::Flow(name))
            if name != "FLOW.GET" && name != "FLOW.HISTORY" && name != "FLOW.QUERY" =>
        {
            Some(name)
        }
        _ => None,
    }
}

/// Prepares one fast-path `FLOW.GET` for wakeup-coalesced batch dispatch;
/// returns `Err(reply)` without side effects if ACL checks or fast decoding
/// fall back to the single-frame path.
pub(in super::super) fn try_prepare_fast_get(
    context: &Context,
    negotiated: Negotiated,
    body: &[u8],
    reply: ReplyTo,
) -> Result<(GetFlow, EncodedGetReply), ReplyTo> {
    if context.check("FLOW.GET").is_err() {
        return Err(reply);
    }
    let Some(command) = request::fast_flow_command("FLOW.GET", body, context.info.client_clock)
    else {
        return Err(reply);
    };
    if context
        .check_keys_visit("FLOW.GET", |emit| keys::visit_flow(&command, emit))
        .is_err()
    {
        return Err(reply);
    }
    let FlowCommand::Get(get) = command else {
        return Err(reply);
    };
    let compact = negotiated.flow_record();
    let done: EncodedGetReply = Box::new(move |result| match result {
        Ok(encoded) => send_encoded_get(reply, encoded.as_deref(), compact),
        Err(error) => failed(reply, &error),
    });
    Ok((get, done))
}

/// Prepares one fast-path `FLOW.HISTORY` for wakeup-coalesced batch dispatch;
/// returns `Err(reply)` without side effects if ACL checks or fast decoding
/// fall back to the single-frame path.
pub(in super::super) fn try_prepare_fast_history(
    context: &Context,
    body: &[u8],
    reply: ReplyTo,
) -> Result<(HistoryQuery, EncodedHistoryReply), ReplyTo> {
    if context.check("FLOW.HISTORY").is_err() {
        return Err(reply);
    }
    let Some(command) = request::fast_flow_command("FLOW.HISTORY", body, context.info.client_clock)
    else {
        return Err(reply);
    };
    if context
        .check_keys_visit("FLOW.HISTORY", |emit| keys::visit_flow(&command, emit))
        .is_err()
    {
        return Err(reply);
    }
    let FlowCommand::History(query) = command else {
        return Err(reply);
    };
    let done: EncodedHistoryReply = Box::new(move |result| match result {
        Ok(encoded) => send_encoded_history(reply, &encoded),
        Err(error) => failed(reply, &error),
    });
    Ok((query, done))
}

/// Prepares one fast-path `FLOW.QUERY` (`Mode::Execute`, `Source::Runs`) for
/// wakeup-coalesced batch dispatch; returns `Err(reply)` without side effects
/// to fall back to the single-frame path on `EXPLAIN`, non-runs sources,
/// refusals, or slow options.
pub(in super::super) fn try_prepare_fast_query(
    context: &Context,
    negotiated: Negotiated,
    body: &[u8],
    reply: ReplyTo,
) -> Result<(Box<Query>, bool, EncodedQueryReply), ReplyTo> {
    if context.check("FLOW.QUERY").is_err() {
        return Err(reply);
    }
    let Some(command) = request::fast_flow_command("FLOW.QUERY", body, context.info.client_clock)
    else {
        return Err(reply);
    };
    if !matches!(
        &command,
        FlowCommand::Query(query) if query.mode == Mode::Execute && query.source == Source::Runs
    ) {
        return Err(reply);
    }
    if context
        .check_keys_visit("FLOW.QUERY", |emit| keys::visit_flow(&command, emit))
        .is_err()
    {
        return Err(reply);
    }
    let FlowCommand::Query(query) = command else {
        return Err(reply);
    };
    let compact = negotiated.flow_query_result();
    let done: EncodedQueryReply = Box::new(move |result| match result {
        Ok(encoded) => send_encoded_query(reply, &encoded, compact),
        Err(error) => failed(reply, &error),
    });
    Ok((query, compact, done))
}

/// Parses and authorizes one plain typed-map Flow command for coalesced
/// `execute_batch` dispatch, replying directly on any parse, deadline, or ACL
/// refusal.
pub(in super::super) fn prepare_coalesceable_flow(
    context: &Context,
    name: &str,
    body: &[u8],
    reply: ReplyTo,
) -> Option<(FlowCommand, Reply<Term>)> {
    if let Err(refusal) = context.check(name) {
        failed(reply, &refusal);
        return None;
    }
    let command =
        if let Some(command) = request::fast_flow_command(name, body, context.info.client_clock) {
            command
        } else {
            let args = match request::options(name, body) {
                Ok(args) => args,
                Err(error) => {
                    refuse(reply, error.message());
                    return None;
                }
            };
            let args = match context.admit(args) {
                Ok(args) => args,
                Err(late) => {
                    crate::session::deadline::refuse(late, reply);
                    return None;
                }
            };
            match flow::parse(name, &args) {
                Ok(command) => command,
                Err(error) => {
                    failed(reply, &error);
                    return None;
                }
            }
        };
    if let Err(refusal) = context.check_keys_visit(name, |emit| keys::visit_flow(&command, emit)) {
        failed(reply, &refusal);
        return None;
    }
    let done: Reply<Term> = Box::new(move |result| match result {
        Ok(term) => send(reply, &term),
        Err(error) => failed(reply, &error),
    });
    Some((command, done))
}
