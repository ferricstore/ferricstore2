//! Typed `PIPELINE` frames (ADR-014): every Flow command in the frame runs
//! as it would alone, and one reply lists each command's outcome in order as
//! Elixir's typed pipeline reply does: `{lane_id, opcode, request_id,
//! status, value}`, with `ok` and the reply, or the refusal's status and
//! its map or message (audit gap G65).
//!
//! Wave 10B parses the outer frame lazily without `Term` allocation, routes
//! hot opcodes through zero-`Term` fast decoders, coalesces consecutive Flow
//! commands into one `FlowService::execute_batch` wakeup burst, and encodes
//! the reply directly into the frame buffer without wrapper `Term` nodes.

use std::sync::{Arc, Mutex, PoisonError};

use wf_application::authorization::keys;
use wf_application::commands::flow::get::GetFlow;
use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::query::fql::{Mode, Source};
use wf_application::commands::flow::{
    self, EncodedGetReply, EncodedQueryReply, FlowCommand, Term, claim,
};
use wf_application::commands::queue::{Reply, ServiceError};

use crate::codec::decode_term_exact;
use crate::frame::{FLAG_CUSTOM_PAYLOAD, Opcode};
use crate::request::{
    self, BorrowedPipeline, BorrowedPipelineCommand, exec_body_is_flow, pong_borrowed,
};
use crate::response::{self, PipelineMeta, PipelineValue};

use super::connection::ReplyTo;
use super::dispatch::{Context, refuse, refuse_request};
use super::generic;

type Outcome = Result<PipelineValue, ServiceError>;

struct PipelineBatches {
    flows: Vec<(FlowCommand, Reply<Term>)>,
    gets: Vec<(GetFlow, EncodedGetReply)>,
    queries: Vec<(Box<Query>, bool, EncodedQueryReply)>,
}

impl PipelineBatches {
    fn with_capacity(cap: usize) -> Self {
        Self {
            flows: Vec::with_capacity(cap),
            gets: Vec::new(),
            queries: Vec::new(),
        }
    }

    fn flush_flows(&mut self, context: &Context) {
        if !self.flows.is_empty() {
            context
                .service
                .execute_batch(std::mem::take(&mut self.flows));
        }
    }

    fn flush_gets(&mut self, context: &Context) {
        if !self.gets.is_empty() {
            context
                .service
                .get_encoded_batch(std::mem::take(&mut self.gets));
        }
    }

    fn flush_queries(&mut self, context: &Context) {
        if !self.queries.is_empty() {
            context
                .service
                .query_encoded_batch(std::mem::take(&mut self.queries));
        }
    }

    fn flush_reads(&mut self, context: &Context) {
        self.flush_gets(context);
        self.flush_queries(context);
    }

    fn flush_all(&mut self, context: &Context) {
        self.flush_flows(context);
        self.flush_reads(context);
    }
}

struct Pending {
    outcomes: Vec<Option<Outcome>>,
    remaining: usize,
    reply: Option<ReplyTo>,
    meta: Vec<PipelineMeta>,
    /// Answer `[status, value]` pairs instead of maps (audit gap G59).
    pairs: bool,
}

fn settle(pending: &Mutex<Pending>, position: usize, outcome: Outcome) {
    let mut state = pending.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(slot) = state.outcomes.get_mut(position) {
        *slot = Some(outcome);
    }
    state.remaining = state.remaining.saturating_sub(1);
    if state.remaining > 0 {
        return;
    }
    let Some(reply) = state.reply.take() else {
        return;
    };
    let outcomes = std::mem::take(&mut state.outcomes);
    let meta = std::mem::take(&mut state.meta);
    let pairs = state.pairs;
    drop(state);
    let cap = response::pipeline_encoded_cap(&outcomes, pairs);
    reply.send_with_cap(0, cap, |out| {
        response::pipeline_outcomes_into(&meta, &outcomes, pairs, out)
    });
}

/// `PING`'s reply: its `message`, or `PONG`, as Elixir's
/// `do_execute(@op_ping)` (audit gap G57).
pub(super) fn pong(body: &Term) -> Term {
    body.get(b"message")
        .cloned()
        .unwrap_or_else(|| Term::text("PONG"))
}

fn decode_body_term(body: Option<&[u8]>) -> Result<Term, ServiceError> {
    match body {
        None => Ok(Term::Map(Vec::new())),
        Some(slice) => decode_term_exact(slice).map_err(|_| {
            ServiceError::rejected("ERR native PIPELINE payload is invalid".to_owned())
        }),
    }
}

fn prepare_flow(
    context: &Context,
    name: &str,
    body: Option<&[u8]>,
) -> Result<FlowCommand, ServiceError> {
    context.check(name)?;
    if let Some(slice) = body
        && let Some(parsed) = request::fast_flow_command(name, slice, context.info.client_clock)
    {
        context.check_keys_visit(name, |emit| keys::visit_flow(&parsed, emit))?;
        return Ok(parsed);
    }
    let raw = decode_body_term(body)?;
    let args = context.admit(raw).map_err(super::deadline::Late::error)?;
    let parsed = flow::parse(name, &args)?;
    context.check_keys_visit(name, |emit| keys::visit_flow(&parsed, emit))?;
    Ok(parsed)
}

fn run_claim(
    context: &Context,
    opcode: Opcode,
    body: Option<&[u8]>,
    done: Box<dyn FnOnce(Outcome) + Send>,
) {
    let name = if opcode == Opcode::FlowReclaim {
        "FLOW.RECLAIM"
    } else {
        "FLOW.CLAIM_DUE"
    };
    if let Err(refusal) = context.check(name) {
        return done(Err(refusal));
    }
    let raw = match decode_body_term(body) {
        Ok(raw) => raw,
        Err(error) => return done(Err(error)),
    };
    let args = match context.admit(raw) {
        Ok(args) => args,
        Err(late) => return done(Err(late.error())),
    };
    match claim::parse(name, &args) {
        Ok(parsed) => {
            if let Err(refusal) =
                context.check_keys_visit(name, |emit| keys::visit_claimed(&parsed.request, emit))
            {
                return done(Err(refusal));
            }
            let shape = parsed.shape;
            context.service.claim(
                parsed.request,
                Box::new(move |result| {
                    done(result.map(|claimed| PipelineValue::Term(claim::reply(shape, claimed))));
                }),
            );
        }
        Err(error) => done(Err(error)),
    }
}

/// Whether a command is a Flow command, which Elixir coordinates across
/// shards, so a `same_shard` pipeline refuses it (audit gap G64).
fn coordinated(command: &BorrowedPipelineCommand<'_>) -> bool {
    match Opcode::from_code(command.opcode) {
        Some(Opcode::CommandExec) => exec_body_is_flow(command.body),
        Some(
            Opcode::Flow(_)
            | Opcode::FlowClaimDue
            | Opcode::FlowReclaim
            | Opcode::FlowCreateMany
            | Opcode::FlowCompleteMany
            | Opcode::FlowCompleteAndClaim
            | Opcode::FlowPushSubscribe
            | Opcode::FlowPushCredit
            | Opcode::FlowPushUnsubscribe,
        ) => true,
        _ => false,
    }
}

fn dispatch_item(
    context: &Context,
    pending: &Arc<Mutex<Pending>>,
    batches: &mut PipelineBatches,
    position: usize,
    command: BorrowedPipelineCommand<'_>,
) {
    let opcode = match Opcode::from_code(command.opcode) {
        Some(Opcode::FlowCompleteMany) => Some(Opcode::Flow("FLOW.COMPLETE_MANY")),
        Some(Opcode::FlowCreateMany) => Some(Opcode::Flow("FLOW.CREATE_MANY")),
        other => other,
    };
    match opcode {
        Some(Opcode::Ping) => match context.check("PING") {
            Ok(()) => settle(
                pending,
                position,
                Ok(PipelineValue::Term(pong_borrowed(command.body))),
            ),
            Err(refusal) => settle(pending, position, Err(refusal)),
        },
        Some(Opcode::Flow(name)) => match prepare_flow(context, name, command.body) {
            Ok(FlowCommand::Get(get)) => {
                // Flush pending writes/other Flow commands before queueing a
                // get batch so `[FLOW.CREATE, FLOW.GET]` stays strictly FIFO.
                batches.flush_flows(context);
                let part = Arc::clone(pending);
                batches.gets.push((
                    get,
                    Box::new(move |result| {
                        let outcome = result.map(|encoded| match encoded {
                            Some(bytes) => PipelineValue::Encoded(bytes),
                            None => PipelineValue::Nil,
                        });
                        settle(&part, position, outcome);
                    }),
                ));
            }
            Ok(FlowCommand::Query(query))
                if query.mode == Mode::Execute && query.source == Source::Runs =>
            {
                // Flush pending writes before queueing zero-`Term` queries so
                // `[FLOW.CREATE, FLOW.QUERY]` stays strictly FIFO.
                batches.flush_flows(context);
                let part = Arc::clone(pending);
                batches.queries.push((
                    query,
                    false,
                    Box::new(move |result| {
                        let outcome = result.map(|encoded| PipelineValue::Encoded(encoded.bytes));
                        settle(&part, position, outcome);
                    }),
                ));
            }
            Ok(parsed) => {
                batches.flush_reads(context);
                let part = Arc::clone(pending);
                batches.flows.push((
                    parsed,
                    Box::new(move |outcome| {
                        settle(&part, position, outcome.map(PipelineValue::Term));
                    }),
                ));
            }
            Err(error) => settle(pending, position, Err(error)),
        },
        Some(op @ (Opcode::FlowClaimDue | Opcode::FlowReclaim)) => {
            batches.flush_all(context);
            let part = Arc::clone(pending);
            run_claim(
                context,
                op,
                command.body,
                Box::new(move |outcome| settle(&part, position, outcome)),
            );
        }
        Some(Opcode::CommandExec) => {
            batches.flush_all(context);
            let part = Arc::clone(pending);
            match decode_body_term(command.body) {
                Ok(raw) => {
                    super::exec::run(
                        context,
                        &raw,
                        Box::new(move |outcome| {
                            settle(&part, position, outcome.map(PipelineValue::Term));
                        }),
                    );
                }
                Err(error) => settle(pending, position, Err(error)),
            }
        }
        _ => {
            let error = match context.check("PIPELINE") {
                Err(refusal @ ServiceError::NoAuth(_)) => refusal,
                _ => ServiceError::rejected(format!(
                    "ERR FSNP opcode {:#06x} is not supported in a pipeline by this server",
                    command.opcode
                )),
            };
            settle(pending, position, Err(error));
        }
    }
}

/// Runs a typed `PIPELINE` frame.
pub(super) fn pipeline(context: &Context, flags: u8, body: &[u8], reply: ReplyTo) {
    if flags & FLAG_CUSTOM_PAYLOAD != 0 {
        return refuse(
            reply,
            "ERR compact PIPELINE requests are not supported by this server",
        );
    }
    let BorrowedPipeline {
        commands,
        same_shard,
        pairs,
    } = match request::pipeline_borrowed(body) {
        Ok(pipeline) => pipeline,
        Err(error) => return refuse_request(reply, &error),
    };
    if same_shard && commands.iter().any(coordinated) {
        return generic::failed(
            reply,
            &ServiceError::BadRequest(
                "ERR native same_shard pipeline contains coordinated command".to_owned(),
            ),
        );
    }
    if commands.is_empty() {
        reply.send_with_cap(0, 7, |out| {
            response::pipeline_outcomes_into(&[], &[], pairs, out)
        });
        return;
    }
    let meta = if pairs {
        Vec::new()
    } else {
        commands
            .iter()
            .map(|command| PipelineMeta {
                lane_id: command.lane_id,
                opcode: command.opcode,
                request_id: command.request_id,
            })
            .collect()
    };
    let pending = Arc::new(Mutex::new(Pending {
        outcomes: (0..commands.len()).map(|_| None).collect(),
        remaining: commands.len(),
        reply: Some(reply),
        meta,
        pairs,
    }));
    let mut batches = PipelineBatches::with_capacity(commands.len());
    for (position, command) in commands.into_iter().enumerate() {
        dispatch_item(context, &pending, &mut batches, position, command);
    }
    batches.flush_all(context);
}
