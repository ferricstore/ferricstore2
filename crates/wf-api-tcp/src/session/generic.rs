//! Flow commands beyond the queue fast path (ADR-014): the typed-map body
//! becomes the command's options, the application reads them, and the reply
//! is the term the node answers with (or its negotiated compact codec for
//! `FLOW.QUERY` `0xA0` and `FLOW.GET` `0x84`).

use wf_application::authorization::keys;
use wf_application::commands::flow::get::GetFlow;
use wf_application::commands::flow::query::eval::EncodedQuery;
use wf_application::commands::flow::query::fql::{Mode, Source};
use wf_application::commands::flow::{self, EncodedGetReply, FlowCommand, claim};
use wf_application::commands::queue::ServiceError;

use crate::frame::{FLAG_COMPRESSED, FLAG_CUSTOM_PAYLOAD, FLAG_MORE_CHUNKS, Header, Opcode};
use crate::request;
use crate::response;

use super::connection::ReplyTo;
use super::dispatch::{Context, Negotiated, refuse};
use super::mutate_many;

/// Runs a typed-map `FLOW.CLAIM_DUE` or `FLOW.RECLAIM`: claims of every
/// shape go through the multi-shard claim, and the reply is built from the
/// claimed records.
pub(super) fn claim(context: &Context, name: &str, body: &[u8], reply: ReplyTo) {
    let args = match request::options(name, body).map(|args| context.admit(args)) {
        Ok(Ok(args)) => args,
        Ok(Err(late)) => return late.refuse(reply),
        Err(error) => return refuse(reply, error.message()),
    };
    let mut parsed = match claim::parse(name, &args) {
        Ok(parsed) => parsed,
        Err(error) => return refuse(reply, &error.to_string()),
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

/// Sends a service error with its status and map.
pub(super) fn failed(reply: ReplyTo, error: &ServiceError) {
    reply.send_with(0, |out| response::service_error_into(error, out));
}

pub(super) fn send(reply: ReplyTo, term: &flow::Term) {
    let cap = term.encoded_len().saturating_add(2);
    reply.send_with_cap(0, cap, |out| response::term_into(term, out));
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
    let cap = encoded.bytes.len().saturating_add(2);
    reply.send_with_cap(flags, cap, |out| {
        out.extend_from_slice(&response::STATUS_OK.to_be_bytes());
        out.extend_from_slice(&encoded.bytes);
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
        reply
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
        Err(late) => return late.refuse(reply),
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

/// Whether `header` is a plain typed-map `FLOW.GET` eligible for pipelined
/// wakeup coalescing.
pub(super) fn is_coalesceable_get(header: &Header) -> bool {
    header.opcode == Opcode::Flow("FLOW.GET").code()
        && header.flags & (FLAG_COMPRESSED | FLAG_MORE_CHUNKS | FLAG_CUSTOM_PAYLOAD) == 0
}

/// Prepares one fast-path `FLOW.GET` for wakeup-coalesced batch dispatch;
/// returns `Err(reply)` without side effects if ACL checks or fast decoding
/// fall back to the single-frame path.
pub(super) fn try_prepare_fast_get(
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
