//! Typed-map request bodies as application [`Term`]s (ADR-014).

use wf_application::commands::flow::Term;

use crate::codec::{TermDecodeError, decode_term_exact};

use super::RequestError;

/// Decodes a typed-map body of command `name`.
///
/// # Errors
/// Refuses a body that is not exactly one typed value, or not a map.
pub fn options(name: &str, body: &[u8]) -> Result<Term, RequestError> {
    let term = decode_term_exact(body).map_err(|error| match error {
        TermDecodeError::Wire(wire) => {
            RequestError::new(format!("ERR native {name} payload is invalid: {wire}"))
        }
        TermDecodeError::UnsignedOutOfRange(value) => {
            RequestError::new(format!("ERR integer {value} is out of range"))
        }
    })?;
    if !matches!(term, Term::Map(_)) {
        return Err(RequestError::new(format!(
            "ERR native {name} payload must be a map"
        )));
    }
    Ok(term)
}

/// A decoded typed `PIPELINE` body.
#[derive(Clone, Debug, PartialEq)]
pub struct Pipeline {
    /// The commands, in order.
    pub commands: Vec<PipelineCommand>,
    /// Atomicity `same_shard`: the client asks the server to check that
    /// every command routes to one shard, which a Flow command,
    /// coordinated across shards, never does (audit gap G64). `none`, the
    /// default, and `per_shard` run each command as it runs alone.
    pub same_shard: bool,
    /// Whether the reply lists `[status, value]` pairs: `return` `pairs`,
    /// or `compact`, whose compact codec this server does not offer, so it
    /// answers Elixir's fallback (audit gap G59).
    pub pairs: bool,
}

/// One command of a typed `PIPELINE` body.
#[derive(Clone, Debug, PartialEq)]
pub struct PipelineCommand {
    /// The command's opcode.
    pub opcode: u16,
    /// Lane named by the client, echoed in the reply.
    pub lane_id: i64,
    /// Request id named by the client, echoed in the reply.
    pub request_id: i64,
    /// The command's typed-map body.
    pub body: Term,
}

/// Decodes a typed `PIPELINE` body: `{atomicity, commands, return}` where
/// each command is `{opcode, lane_id, request_id, body}`.
///
/// # Errors
/// Refuses a body that is not that shape, and, as a bad request, an
/// atomicity Elixir does not take.
pub fn pipeline(body: &[u8]) -> Result<Pipeline, RequestError> {
    let invalid = || RequestError::new("ERR native PIPELINE payload is invalid");
    let Term::Map(entries) = options("PIPELINE", body)? else {
        return Err(invalid());
    };
    let mut same_shard = false;
    let mut pairs = false;
    let mut raw_commands: Option<Vec<Term>> = None;
    let mut saw_atomicity = false;
    let mut saw_return = false;
    let mut saw_commands = false;
    for (key, value) in entries {
        match key.as_slice() {
            b"atomicity" if !saw_atomicity => {
                saw_atomicity = true;
                same_shard = parse_atomicity(&value)?;
            }
            b"return" if !saw_return => {
                saw_return = true;
                pairs = matches!(
                    value,
                    Term::Bin(mode) if mode.as_slice() == b"pairs" || mode.as_slice() == b"compact"
                );
            }
            b"commands" if !saw_commands => {
                saw_commands = true;
                if let Term::List(commands) = value {
                    raw_commands = Some(commands);
                }
            }
            _ => {}
        }
    }
    let Some(raw_commands) = raw_commands else {
        return Err(invalid());
    };
    let mut commands = Vec::with_capacity(raw_commands.len());
    for command in raw_commands {
        commands.push(parse_pipeline_command(command).ok_or_else(invalid)?);
    }
    Ok(Pipeline {
        commands,
        same_shard,
        pairs,
    })
}

fn parse_atomicity(value: &Term) -> Result<bool, RequestError> {
    match value {
        Term::Bin(mode) => match mode.as_slice() {
            b"none" | b"per_shard" => Ok(false),
            b"same_shard" => Ok(true),
            other => Err(RequestError::bad(format!(
                "ERR native unsupported pipeline atomicity {}",
                String::from_utf8_lossy(other)
            ))),
        },
        _ => Err(RequestError::bad(
            "ERR native field atomicity must be binary",
        )),
    }
}

fn parse_pipeline_command(command: Term) -> Option<PipelineCommand> {
    let Term::Map(entries) = command else {
        return None;
    };
    let mut opcode: Option<u16> = None;
    let mut lane_id: Option<i64> = None;
    let mut request_id: Option<i64> = None;
    let mut body: Option<Term> = None;
    for (key, value) in entries {
        match key.as_slice() {
            b"opcode" if opcode.is_none() => {
                let Term::Int(raw) = value else {
                    return None;
                };
                opcode = Some(u16::try_from(raw).ok()?);
            }
            b"lane_id" if lane_id.is_none() => {
                if let Term::Int(raw) = value {
                    lane_id = Some(raw);
                }
            }
            b"request_id" if request_id.is_none() => {
                if let Term::Int(raw) = value {
                    request_id = Some(raw);
                }
            }
            b"body" if body.is_none() => {
                body = Some(value);
            }
            _ => {}
        }
    }
    Some(PipelineCommand {
        opcode: opcode?,
        lane_id: lane_id.unwrap_or(0),
        request_id: request_id.unwrap_or(0),
        body: body.unwrap_or(Term::Map(Vec::new())),
    })
}
