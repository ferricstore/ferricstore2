//! Flow commands beyond the queue fast path (ADR-014): the typed-map body
//! becomes the command's options, the application reads them, and the reply
//! is the term the node answers with (or its negotiated compact codec for
//! `FLOW.QUERY` `0xA0` and `FLOW.GET` `0x84`).

mod prepare;

use wf_application::authorization::keys;
use wf_application::commands::flow::claim::ClaimReturn;
use wf_application::commands::flow::query::eval::EncodedQuery;
use wf_application::commands::flow::query::fql::{Mode, Source};
use wf_application::commands::flow::{self, FlowCommand, claim};
use wf_application::commands::queue::{PackedClaimedFlows, ServiceError};

use crate::frame::FLAG_CUSTOM_PAYLOAD;
use crate::request::{self, ClaimShape};
use crate::response;

use super::connection::{INLINE_BODY_CAP, ReplyTo};
use super::dispatch::{Context, Negotiated, refuse};
use super::mutate_many;

pub(super) use prepare::{
    coalesceable_flow_name, is_coalesceable_get, is_coalesceable_history, is_coalesceable_query,
    prepare_coalesceable_flow, try_prepare_fast_get, try_prepare_fast_history,
    try_prepare_fast_query,
};

/// Runs a typed-map `FLOW.CLAIM_DUE` or `FLOW.RECLAIM`: claims returning job
/// maps or compact job arrays stay packed end-to-end without constructing full
/// record terms, while record and attribute shapes use the unpacked claim path.
pub(super) fn claim(context: &Context, name: &str, body: &[u8], reply: ReplyTo) {
    let mut parsed =
        if let Some(parsed) = request::fast_claim(name, body, context.info.client_clock) {
            parsed
        } else {
            let args = match request::options(name, body).map(|args| context.admit(args)) {
                Ok(Ok(args)) => args,
                Ok(Err(late)) => return super::deadline::refuse(late, reply),
                Err(error) => return refuse(reply, error.message()),
            };
            match claim::parse(name, &args) {
                Ok(parsed) => parsed,
                Err(error) => return refuse(reply, &error.to_string()),
            }
        };
    if let Err(refusal) =
        context.check_keys_visit(name, |emit| keys::visit_claimed(&parsed.request, emit))
    {
        return failed(reply, &refusal);
    }
    if parsed.request.block_ms.is_some() {
        parsed.request.cancellation = Some(context.closed.clone());
    }
    let shape = parsed.shape;
    if matches!(
        shape,
        ClaimReturn::Jobs | ClaimReturn::JobsCompact | ClaimReturn::JobsCompactState
    ) {
        let flow_type = if shape == ClaimReturn::Jobs {
            parsed.request.flow_type.clone()
        } else {
            Vec::new()
        };
        parsed.request.records = None;
        return context.service.claim_due_packed(
            parsed.request,
            Box::new(move |result| match result {
                Ok(flows) => send_packed_typed_claim(reply, shape, &flow_type, &flows),
                // A governed claim's refusal is a map (ADR-014 step 15), and
                // an overload is the busy reply (ADR-017).
                Err(error) => failed(reply, &error),
            }),
        );
    }
    context.service.claim(
        parsed.request,
        Box::new(move |result| match result {
            Ok(claimed) => send(reply, &claim::reply(shape, claimed)),
            // A governed claim's refusal is a map (ADR-014 step 15), and
            // an overload is the busy reply (ADR-017).
            Err(error) => failed(reply, &error),
        }),
    );
}

fn send_packed_typed_claim(
    reply: ReplyTo,
    shape: ClaimReturn,
    flow_type: &[u8],
    flows: &PackedClaimedFlows,
) {
    if flows.items.is_empty() {
        reply.send(0, &[0, 0, 5, 0, 0, 0, 0]);
        return;
    }
    let per_item = if shape == ClaimReturn::Jobs {
        128_usize.saturating_add(flow_type.len())
    } else {
        48
    };
    let cap = flows
        .data
        .len()
        .saturating_add(flows.items.len().saturating_mul(per_item))
        .saturating_add(16);
    reply.send_with_cap(0, cap, |out| match shape {
        ClaimReturn::Jobs => response::typed_claim_job_maps_into(flow_type, flows, out),
        ClaimReturn::JobsCompact => response::typed_claim_packed_into(flows, ClaimShape::Jobs, out),
        ClaimReturn::JobsCompactState => {
            response::typed_claim_packed_into(flows, ClaimShape::JobsState, out)
        }
        _ => Ok(()),
    });
}

/// Sends a service error with its status and map.
pub(super) fn failed(reply: ReplyTo, error: &ServiceError) {
    reply.send_with(0, |out| response::service_error_into(error, out));
}

pub(super) fn send(reply: ReplyTo, term: &flow::Term) {
    match term {
        flow::Term::Nil => reply.send(0, &[0, 0, 0]),
        flow::Term::Bool(flag) => reply.send(0, &[0, 0, if *flag { 1 } else { 2 }]),
        flow::Term::Int(value) => {
            let [b0, b1, b2, b3, b4, b5, b6, b7] = value.to_be_bytes();
            reply.send(0, &[0, 0, 3, b0, b1, b2, b3, b4, b5, b6, b7]);
        }
        flow::Term::Bin(bytes) if bytes.len().saturating_add(7) <= INLINE_BODY_CAP => {
            reply.send_ok_text(bytes);
        }
        flow::Term::List(items) if items.is_empty() => reply.send(0, &[0, 0, 5, 0, 0, 0, 0]),
        _ => {
            let cap = term.encoded_len().saturating_add(2);
            reply.send_with_cap(0, cap, |out| response::term_into(term, out));
        }
    }
}

fn send_compact_query(reply: ReplyTo, term: &flow::Term) {
    let cap = term.encoded_len().saturating_add(2);
    reply.send_with_dynamic_flags(cap, |out| {
        if response::compact_query_result_into(term, out)? {
            Ok(FLAG_CUSTOM_PAYLOAD)
        } else {
            response::term_into(term, out)?;
            Ok(0)
        }
    });
}

fn send_encoded_query(reply: ReplyTo, encoded: &EncodedQuery, want_compact: bool) {
    if !encoded.compact
        && want_compact
        && let Some((term, [])) = flow::Term::decode(&encoded.bytes)
    {
        return send_compact_query(reply, &term);
    }
    let flags = if encoded.compact {
        FLAG_CUSTOM_PAYLOAD
    } else {
        0
    };
    let body_len = encoded.bytes.len().saturating_add(2);
    if body_len <= INLINE_BODY_CAP {
        reply.send_inline_body(flags, body_len, |dst| {
            if let Some(status) = dst.get_mut(..2) {
                status.copy_from_slice(&response::STATUS_OK.to_be_bytes());
            }
            if let Some(payload) = dst.get_mut(2..) {
                payload.copy_from_slice(&encoded.bytes);
            }
        });
        return;
    }
    reply.send_with_cap(flags, body_len, |out| {
        out.extend_from_slice(&response::STATUS_OK.to_be_bytes());
        out.extend_from_slice(&encoded.bytes);
        Ok(())
    });
}

fn send_encoded_history(reply: ReplyTo, bytes: &[u8]) {
    let body_len = bytes.len().saturating_add(2);
    if body_len <= INLINE_BODY_CAP {
        reply.send_inline_body(0, body_len, |dst| {
            if let Some(status) = dst.get_mut(..2) {
                status.copy_from_slice(&response::STATUS_OK.to_be_bytes());
            }
            if let Some(payload) = dst.get_mut(2..) {
                payload.copy_from_slice(bytes);
            }
        });
        return;
    }
    reply.send_with_cap(0, body_len, |out| {
        out.extend_from_slice(&response::STATUS_OK.to_be_bytes());
        out.extend_from_slice(bytes);
        Ok(())
    });
}

fn send_encoded_get(reply: ReplyTo, encoded: Option<&[u8]>, compact: bool) {
    let Some(bytes) = encoded else {
        return reply.send(0, &[0, 0, 0]);
    };
    let cap = bytes.len().saturating_add(2);
    if compact {
        reply.send_with_dynamic_flags(cap, |out| {
            if response::compact_flow_record_from_typed_into(bytes, out)? {
                Ok(FLAG_CUSTOM_PAYLOAD)
            } else {
                out.extend_from_slice(&response::STATUS_OK.to_be_bytes());
                out.extend_from_slice(bytes);
                Ok(0)
            }
        });
    } else {
        reply.send_with_cap(0, cap, |out| {
            out.extend_from_slice(&response::STATUS_OK.to_be_bytes());
            out.extend_from_slice(bytes);
            Ok(())
        });
    }
}

#[derive(Clone, Copy)]
enum ReplyCodec {
    Typed,
    QueryCompact,
    RecordCompact,
}

fn reply_codec(name: &str, negotiated: Negotiated) -> ReplyCodec {
    match name {
        "FLOW.QUERY" if negotiated.flow_query_result() => ReplyCodec::QueryCompact,
        "FLOW.GET" if negotiated.flow_record() => ReplyCodec::RecordCompact,
        _ => ReplyCodec::Typed,
    }
}

/// Runs command `name` with a typed-map body, or a compact body when `flags`
/// say so.
pub(super) fn flow(
    context: &Context,
    negotiated: Negotiated,
    name: &str,
    flags: u8,
    body: &[u8],
    reply: ReplyTo,
) {
    if name == "FLOW.VALUE.MGET" && request::is_compact(flags) {
        let mget = match request::compact_value_mget(body) {
            Ok(mget) => mget,
            Err(error) => return refuse(reply, error.message()),
        };
        let command = FlowCommand::ValueMget(mget);
        if let Err(refusal) =
            context.check_keys_visit(name, |emit| keys::visit_flow(&command, emit))
        {
            return failed(reply, &refusal);
        }
        return execute_with_codec(context, command, ReplyCodec::Typed, reply);
    }
    let reply = if request::is_compact(flags) {
        let Some(reply) = mutate_many::try_direct_compact(context, name, body, reply) else {
            return;
        };
        match request::compact_many_atomic_command(name, body, context.info.client_clock) {
            Ok(Some(command)) => {
                if let Err(refusal) =
                    context.check_keys_visit(name, |emit| keys::visit_flow(&command, emit))
                {
                    return failed(reply, &refusal);
                }
                return execute_with_codec(context, command, reply_codec(name, negotiated), reply);
            }
            Ok(None) => reply,
            Err(error) => return refuse(reply, error.message()),
        }
    } else {
        reply
    };
    if !request::is_compact(flags)
        && let Some(command) = request::fast_flow_command(name, body, context.info.client_clock)
    {
        if let Err(refusal) =
            context.check_keys_visit(name, |emit| keys::visit_flow(&command, emit))
        {
            return failed(reply, &refusal);
        }
        return execute_with_codec(context, command, reply_codec(name, negotiated), reply);
    }
    let decoded = if request::is_compact(flags) {
        request::many_options(name, body)
    } else {
        request::options(name, body)
    };
    match decoded {
        Ok(args) => run_with_codec(context, name, args, reply_codec(name, negotiated), reply),
        Err(error) => refuse(reply, error.message()),
    }
}

fn run_with_codec(
    context: &Context,
    name: &str,
    args: flow::Term,
    codec: ReplyCodec,
    reply: ReplyTo,
) {
    let args = match context.admit(args) {
        Ok(args) => args,
        Err(late) => return super::deadline::refuse(late, reply),
    };
    let command = match flow::parse(name, &args) {
        Ok(command) => command,
        Err(error) => return failed(reply, &error),
    };
    if let Err(refusal) = context.check_keys_visit(name, |emit| keys::visit_flow(&command, emit)) {
        return failed(reply, &refusal);
    }
    execute_with_codec(context, command, codec, reply);
}

fn execute_with_codec(context: &Context, command: FlowCommand, codec: ReplyCodec, reply: ReplyTo) {
    if let FlowCommand::Get(get) = command {
        let compact = matches!(codec, ReplyCodec::RecordCompact);
        return context.service.get_encoded(
            get,
            Box::new(move |result| match result {
                Ok(encoded) => send_encoded_get(reply, encoded.as_deref(), compact),
                Err(error) => failed(reply, &error),
            }),
        );
    }
    if let FlowCommand::History(query) = command {
        return context.service.history_encoded(
            query,
            Box::new(move |result| match result {
                Ok(encoded) => send_encoded_history(reply, &encoded),
                Err(error) => failed(reply, &error),
            }),
        );
    }
    if let FlowCommand::Query(query) = command {
        if query.mode == Mode::Execute && query.source == Source::Runs {
            let compact = matches!(codec, ReplyCodec::QueryCompact);
            return context.service.query_encoded(
                query,
                compact,
                Box::new(move |result| match result {
                    Ok(encoded) => send_encoded_query(reply, &encoded, compact),
                    Err(error) => failed(reply, &error),
                }),
            );
        }
        return context.service.execute(
            FlowCommand::Query(query),
            Box::new(move |result| match result {
                Ok(term) => match codec {
                    ReplyCodec::Typed | ReplyCodec::RecordCompact => send(reply, &term),
                    ReplyCodec::QueryCompact => send_compact_query(reply, &term),
                },
                Err(error) => failed(reply, &error),
            }),
        );
    }
    context.service.execute(
        command,
        Box::new(move |result| match result {
            Ok(term) => match codec {
                ReplyCodec::Typed | ReplyCodec::RecordCompact => send(reply, &term),
                ReplyCodec::QueryCompact => send_compact_query(reply, &term),
            },
            Err(error) => failed(reply, &error),
        }),
    );
}
