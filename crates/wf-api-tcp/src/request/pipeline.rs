//! Zero-`Term` lazy borrowed `PIPELINE` (`0x000E`) decoder (ADR-014, Wave 10B):
//! validates the wire frame once and slices each sub-command's `"body"` bytes
//! directly out of the incoming frame so hot sub-commands bypass `Term::Map`
//! allocation completely.

use wf_application::commands::flow::Term;

use crate::codec::{
    DecodeError, MAX_DEPTH, MAX_ITEMS, MIN_ENTRY_BYTES, MIN_VALUE_BYTES, Reader, TermDecodeError,
    collection, skip_term,
};

use super::RequestError;

/// A borrowed typed `PIPELINE` body referencing the incoming frame bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BorrowedPipeline<'a> {
    pub(crate) commands: Vec<BorrowedPipelineCommand<'a>>,
    pub(crate) same_shard: bool,
    pub(crate) pairs: bool,
}

/// One sub-command inside a typed `PIPELINE` body, with its raw `"body"` value
/// left unparsed as a borrowed slice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BorrowedPipelineCommand<'a> {
    pub(crate) opcode: u16,
    pub(crate) lane_id: i64,
    pub(crate) request_id: i64,
    pub(crate) body: Option<&'a [u8]>,
}

fn wire_error(error: TermDecodeError) -> RequestError {
    match error {
        TermDecodeError::Wire(wire) => {
            RequestError::new(format!("ERR native PIPELINE payload is invalid: {wire}"))
        }
        TermDecodeError::UnsignedOutOfRange(value) => {
            RequestError::new(format!("ERR integer {value} is out of range"))
        }
    }
}

fn invalid_pipeline() -> RequestError {
    RequestError::new("ERR native PIPELINE payload is invalid")
}

fn read_borrowed_bin<'a>(
    reader: &mut Reader<'a>,
    depth: usize,
    budget: &mut usize,
) -> Result<Option<&'a [u8]>, TermDecodeError> {
    let slice = skip_term(reader, depth, budget)?;
    let mut sub = Reader::new(slice);
    if sub.u8() == Some(4) {
        Ok(sub.bin())
    } else {
        Ok(None)
    }
}

fn read_borrowed_int(
    reader: &mut Reader<'_>,
    depth: usize,
    budget: &mut usize,
) -> Result<Option<i64>, TermDecodeError> {
    let slice = skip_term(reader, depth, budget)?;
    let mut sub = Reader::new(slice);
    match sub.u8() {
        Some(3) => Ok(sub.i64()),
        Some(8) => Ok(sub.u64().and_then(|v| i64::try_from(v).ok())),
        _ => Ok(None),
    }
}

fn parse_atomicity(mode: Option<&[u8]>) -> Result<bool, RequestError> {
    match mode {
        Some(b"none" | b"per_shard") => Ok(false),
        Some(b"same_shard") => Ok(true),
        Some(other) => Err(RequestError::bad(format!(
            "ERR native unsupported pipeline atomicity {}",
            String::from_utf8_lossy(other)
        ))),
        None => Err(RequestError::bad(
            "ERR native field atomicity must be binary",
        )),
    }
}

fn parse_command<'a>(
    reader: &mut Reader<'a>,
    depth: usize,
    budget: &mut usize,
) -> Result<Option<BorrowedPipelineCommand<'a>>, TermDecodeError> {
    let slice = reader.remaining();
    if slice.first() != Some(&6) {
        let _ = skip_term(reader, depth, budget)?;
        return Ok(None);
    }
    let _tag = reader.u8();
    let (count, inner) =
        collection(reader, depth, budget, MIN_ENTRY_BYTES).map_err(TermDecodeError::Wire)?;
    let mut opcode: Option<u16> = None;
    let mut bad_opcode = false;
    let mut lane_id: Option<i64> = None;
    let mut request_id: Option<i64> = None;
    let mut body: Option<&'a [u8]> = None;

    for _ in 0..count {
        let key = reader
            .bin()
            .ok_or(TermDecodeError::Wire(DecodeError::Truncated))?;
        match key {
            b"opcode" if opcode.is_none() && !bad_opcode => {
                match read_borrowed_int(reader, inner, budget)? {
                    Some(raw) => match u16::try_from(raw) {
                        Ok(code) => opcode = Some(code),
                        Err(_) => bad_opcode = true,
                    },
                    None => bad_opcode = true,
                }
            }
            b"lane_id" if lane_id.is_none() => {
                lane_id = read_borrowed_int(reader, inner, budget)?;
            }
            b"request_id" if request_id.is_none() => {
                request_id = read_borrowed_int(reader, inner, budget)?;
            }
            b"body" if body.is_none() => {
                body = Some(skip_term(reader, inner, budget)?);
            }
            _ => {
                let _ = skip_term(reader, inner, budget)?;
            }
        }
    }
    if bad_opcode {
        return Ok(None);
    }
    let Some(opcode) = opcode else {
        return Ok(None);
    };
    Ok(Some(BorrowedPipelineCommand {
        opcode,
        lane_id: lane_id.unwrap_or(0),
        request_id: request_id.unwrap_or(0),
        body,
    }))
}

fn parse_commands_list<'a>(
    reader: &mut Reader<'a>,
    depth: usize,
    budget: &mut usize,
) -> Result<(Option<Vec<BorrowedPipelineCommand<'a>>>, bool), RequestError> {
    if reader.remaining().first() != Some(&5) {
        let _ = skip_term(reader, depth, budget).map_err(wire_error)?;
        return Ok((None, false));
    }
    let _tag = reader.u8();
    let (cmd_count, cmd_depth) = collection(reader, depth, budget, MIN_VALUE_BYTES)
        .map_err(|wire| wire_error(TermDecodeError::Wire(wire)))?;
    let mut list = Vec::with_capacity(cmd_count);
    let mut invalid_command = false;
    for _ in 0..cmd_count {
        match parse_command(reader, cmd_depth, budget).map_err(wire_error)? {
            Some(cmd) => list.push(cmd),
            None => invalid_command = true,
        }
    }
    Ok((Some(list), invalid_command))
}

/// Decodes a typed `PIPELINE` body without constructing intermediate `Term`
/// trees for the outer envelope or any sub-command body.
///
/// # Errors
/// Matches [`super::pipeline`] on every malformed frame, depth/budget error,
/// trailing-byte error, and unsupported atomicity.
pub(crate) fn pipeline_borrowed(body: &[u8]) -> Result<BorrowedPipeline<'_>, RequestError> {
    let mut reader = Reader::new(body);
    let mut budget = MAX_ITEMS;
    if body.first() != Some(&6) {
        let _ = skip_term(&mut reader, MAX_DEPTH, &mut budget).map_err(wire_error)?;
        if !reader.is_empty() {
            return Err(wire_error(TermDecodeError::Wire(
                DecodeError::TrailingBytes,
            )));
        }
        return Err(RequestError::new(
            "ERR native PIPELINE payload must be a map",
        ));
    }
    let _tag = reader.u8();
    let (count, inner) = collection(&mut reader, MAX_DEPTH, &mut budget, MIN_ENTRY_BYTES)
        .map_err(|wire| wire_error(TermDecodeError::Wire(wire)))?;

    let mut same_shard = false;
    let mut pairs = false;
    let mut saw_atomicity = false;
    let mut saw_return = false;
    let mut saw_commands = false;
    let mut atomicity_err: Option<RequestError> = None;
    let mut commands: Option<Vec<BorrowedPipelineCommand<'_>>> = None;
    let mut invalid_command = false;

    for _ in 0..count {
        let key = reader
            .bin()
            .ok_or_else(|| wire_error(TermDecodeError::Wire(DecodeError::Truncated)))?;
        match key {
            b"atomicity" if !saw_atomicity => {
                saw_atomicity = true;
                let mode =
                    read_borrowed_bin(&mut reader, inner, &mut budget).map_err(wire_error)?;
                match parse_atomicity(mode) {
                    Ok(flag) => same_shard = flag,
                    Err(error) => atomicity_err = Some(error),
                }
            }
            b"return" if !saw_return => {
                saw_return = true;
                let mode =
                    read_borrowed_bin(&mut reader, inner, &mut budget).map_err(wire_error)?;
                pairs = matches!(mode, Some(b"pairs" | b"compact"));
            }
            b"commands" if !saw_commands => {
                saw_commands = true;
                let (parsed, bad) = parse_commands_list(&mut reader, inner, &mut budget)?;
                commands = parsed;
                invalid_command |= bad;
            }
            _ => {
                let _ = skip_term(&mut reader, inner, &mut budget).map_err(wire_error)?;
            }
        }
    }
    if !reader.is_empty() {
        return Err(wire_error(TermDecodeError::Wire(
            DecodeError::TrailingBytes,
        )));
    }
    if let Some(error) = atomicity_err {
        return Err(error);
    }
    if invalid_command {
        return Err(invalid_pipeline());
    }
    let Some(commands) = commands else {
        return Err(invalid_pipeline());
    };
    Ok(BorrowedPipeline {
        commands,
        same_shard,
        pairs,
    })
}

/// Checks whether a borrowed `COMMAND_EXEC` map body names a `FLOW.*` command
/// without allocating a `Term::Map`.
pub(crate) fn exec_body_is_flow(body: Option<&[u8]>) -> bool {
    let Some(bytes) = body else {
        return false;
    };
    let mut reader = Reader::new(bytes);
    if reader.u8() != Some(6) {
        return false;
    }
    let Some(count) = reader.count(MIN_ENTRY_BYTES) else {
        return false;
    };
    let mut budget = MAX_ITEMS;
    for _ in 0..count {
        let Some(key) = reader.bin() else {
            return false;
        };
        let Ok(slice) = skip_term(&mut reader, MAX_DEPTH, &mut budget) else {
            return false;
        };
        if key == b"command" {
            let mut sub = Reader::new(slice);
            return sub.u8() == Some(4)
                && sub.bin().is_some_and(|name| {
                    name.get(..5)
                        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"FLOW."))
                });
        }
    }
    false
}

/// Decodes a borrowed `PING` body (`{message: ...}` or default `PONG`) without
/// allocating a `Term::Map` when the message is absent or a binary.
pub(crate) fn pong_borrowed(body: Option<&[u8]>) -> Term {
    let Some(bytes) = body else {
        return Term::text("PONG");
    };
    let mut reader = Reader::new(bytes);
    if reader.u8() != Some(6) {
        return Term::text("PONG");
    }
    let Some(count) = reader.count(MIN_ENTRY_BYTES) else {
        return Term::text("PONG");
    };
    let mut budget = MAX_ITEMS;
    for _ in 0..count {
        let Some(key) = reader.bin() else {
            return Term::text("PONG");
        };
        let Ok(slice) = skip_term(&mut reader, MAX_DEPTH, &mut budget) else {
            return Term::text("PONG");
        };
        if key == b"message" {
            return crate::codec::decode_term_exact(slice).unwrap_or_else(|_| Term::text("PONG"));
        }
    }
    Term::text("PONG")
}

#[cfg(test)]
mod tests;
