//! Typed `PIPELINE` frames (ADR-014): every Flow command in the frame runs
//! as it would alone, and one reply lists each command's outcome in order as
//! Elixir's typed pipeline reply does: `{lane_id, opcode, request_id,
//! status, value}`, with `ok` and the reply, or the refusal's status and
//! its map or message (audit gap G65).

use std::sync::{Arc, Mutex, PoisonError};

use wf_application::authorization::keys;
use wf_application::commands::flow::{self, Term, claim};
use wf_application::commands::queue::ServiceError;

use crate::frame::{FLAG_CUSTOM_PAYLOAD, Opcode};
use crate::request::{self, Pipeline, PipelineCommand};
use crate::response;

use super::connection::ReplyTo;
use super::dispatch::{Context, refuse, refuse_request};
use super::generic;

type Outcome = Result<Term, ServiceError>;

struct CommandMeta {
    lane_id: i64,
    opcode: u16,
    request_id: i64,
}

struct Pending {
    outcomes: Vec<Option<Outcome>>,
    remaining: usize,
    reply: Option<ReplyTo>,
    meta: Vec<CommandMeta>,
    /// Answer `[status, value]` pairs instead of maps (audit gap G59).
    pairs: bool,
}

/// A refused command's item status and value, as Elixir's
/// `pipeline_result` lists them: the refusal's status, and its map or text.
fn refused(error: ServiceError) -> (&'static str, Term) {
    let text = |error: &ServiceError| Term::Bin(error.to_string().into_bytes());
    match error {
        // Every query failure is a bad request (`Failure::status`).
        ServiceError::Query(failure) => ("bad_request", failure.payload()),
        ServiceError::Governance(denial) => ("error", denial.payload()),
        ServiceError::BadRequest(message) => ("bad_request", Term::Bin(message.into_bytes())),
        ServiceError::Busy => ("busy", text(&error)),
        ServiceError::NoAuth(message) => ("auth", Term::Bin(message.into_bytes())),
        ServiceError::NoPerm(message) => ("noperm", Term::Bin(message.into_bytes())),
        ServiceError::Reroute => ("reroute", text(&error)),
        other => ("error", text(&other)),
    }
}

fn item(command: &CommandMeta, outcome: Outcome, pairs: bool) -> Term {
    let (status, value) = match outcome {
        Ok(value) => ("ok", value),
        Err(error) => refused(error),
    };
    if pairs {
        return Term::List(vec![Term::text(status), value]);
    }
    flow::term::map(vec![
        ("lane_id", Term::Int(command.lane_id)),
        ("opcode", Term::Int(i64::from(command.opcode))),
        ("request_id", Term::Int(command.request_id)),
        ("status", Term::text(status)),
        ("value", value),
    ])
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
    let pairs = state.pairs;
    let items: Vec<Term> = state
        .meta
        .iter()
        .zip(outcomes)
        .map(|(command, outcome)| {
            item(
                command,
                outcome.unwrap_or(Err(ServiceError::Unavailable)),
                pairs,
            )
        })
        .collect();
    drop(state);
    let reply_term = Term::List(items);
    let cap = reply_term.encoded_len().saturating_add(2);
    reply.send_with_cap(0, cap, |out| response::term_into(&reply_term, out));
}

/// `PING`'s reply: its `message`, or `PONG`, as Elixir's
/// `do_execute(@op_ping)` (audit gap G57).
pub(super) fn pong(body: &Term) -> Term {
    body.get(b"message")
        .cloned()
        .unwrap_or_else(|| Term::text("PONG"))
}

fn run(context: &Context, command: PipelineCommand, done: Box<dyn FnOnce(Outcome) + Send>) {
    // A batch's typed-map body runs as its Flow command, as it does alone
    // (audit gap G58).
    let opcode = match Opcode::from_code(command.opcode) {
        Some(Opcode::FlowCompleteMany) => Some(Opcode::Flow("FLOW.COMPLETE_MANY")),
        Some(Opcode::FlowCreateMany) => Some(Opcode::Flow("FLOW.CREATE_MANY")),
        other => other,
    };
    match opcode {
        Some(Opcode::Ping) => done(Ok(pong(&command.body))),
        Some(Opcode::Flow(name)) => match context.admit(command.body) {
            Ok(args) => match flow::parse(name, &args) {
                Ok(parsed) => match context.check_keys(name, || keys::flow(&parsed)) {
                    Ok(()) => context.service.execute(parsed, done),
                    Err(refusal) => done(Err(refusal)),
                },
                Err(error) => done(Err(error)),
            },
            Err(late) => done(Err(late.error())),
        },
        Some(opcode @ (Opcode::FlowClaimDue | Opcode::FlowReclaim)) => {
            let name = if opcode == Opcode::FlowReclaim {
                "FLOW.RECLAIM"
            } else {
                "FLOW.CLAIM_DUE"
            };
            let args = match context.admit(command.body) {
                Ok(args) => args,
                Err(late) => return done(Err(late.error())),
            };
            match claim::parse(name, &args) {
                Ok(parsed) => {
                    if let Err(refusal) =
                        context.check_keys(name, || keys::claimed(&parsed.request))
                    {
                        return done(Err(refusal));
                    }
                    let shape = parsed.shape;
                    context.service.claim(
                        parsed.request,
                        Box::new(move |result| {
                            done(result.map(|claimed| claim::reply(shape, claimed)));
                        }),
                    );
                }
                Err(error) => done(Err(error)),
            }
        }
        Some(Opcode::CommandExec) => super::exec::run(context, &command.body, done),
        _ => done(Err(ServiceError::rejected(format!(
            "ERR FSNP opcode {:#06x} is not supported in a pipeline by this server",
            command.opcode
        )))),
    }
}

/// Whether a command is a Flow command, which Elixir coordinates across
/// shards, so a `same_shard` pipeline refuses it (audit gap G64).
fn coordinated(command: &PipelineCommand) -> bool {
    match Opcode::from_code(command.opcode) {
        Some(Opcode::CommandExec) => matches!(
            command.body.get(b"command"),
            Some(Term::Bin(name)) if name.get(..5).is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"FLOW."))
        ),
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

/// Runs a typed `PIPELINE` frame.
pub(super) fn pipeline(context: &Context, flags: u8, body: &[u8], reply: ReplyTo) {
    if flags & FLAG_CUSTOM_PAYLOAD != 0 {
        return refuse(
            reply,
            "ERR compact PIPELINE requests are not supported by this server",
        );
    }
    let Pipeline {
        commands,
        same_shard,
        pairs,
    } = match request::pipeline(body) {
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
        let empty = Term::List(Vec::new());
        reply.send_with(0, |out| response::term_into(&empty, out));
        return;
    }
    let meta = commands
        .iter()
        .map(|command| CommandMeta {
            lane_id: command.lane_id,
            opcode: command.opcode,
            request_id: command.request_id,
        })
        .collect();
    let pending = Arc::new(Mutex::new(Pending {
        outcomes: (0..commands.len()).map(|_| None).collect(),
        remaining: commands.len(),
        reply: Some(reply),
        meta,
        pairs,
    }));
    for (position, command) in commands.into_iter().enumerate() {
        let part = Arc::clone(&pending);
        run(
            context,
            command,
            Box::new(move |outcome| settle(&part, position, outcome)),
        );
    }
}
