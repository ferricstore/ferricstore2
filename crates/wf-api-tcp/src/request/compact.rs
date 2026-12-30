//! Compact request bodies: `FLOW.CLAIM_DUE` (tag `0x91`) and
//! `FLOW.COMPLETE_MANY` (tags `0x92`, and `0x93` for ok-on-success).

use std::sync::Arc;

use wf_application::commands::flow::claim;
use wf_application::commands::queue::{PackedCompleteFlows, PackedCompleteItem, Preference};

use crate::codec::Reader;
use crate::frame::FLAG_CUSTOM_PAYLOAD;

use super::{
    ClaimDue, ClaimShape, CompleteItem, CompleteMany, Partitions, Preferred, RequestError,
};

pub(super) const CLAIM_DUE_TAG: u8 = 0x91;
const COMPLETE_MANY_TAG: u8 = 0x92;
const COMPLETE_MANY_OK_TAG: u8 = 0x93;
const COMPLETE_AND_CLAIM_TAG: u8 = 0x9F;
/// Smallest completion item: id, partition and lease lengths plus fencing.
const MIN_COMPLETE_ITEM_BYTES: usize = 20;
/// Set in a partition mode when the partitions the claim prefers follow
/// (ADR-050).
const PREFERS: u8 = 0x80;
/// Set in a partition mode when the states the claim prefers follow (ADR-066).
const PREFERS_STATES: u8 = 0x40;
/// Smallest name of a partition or state: its length.
const MIN_NAME_BYTES: usize = 4;

/// Returns the payload tag and a reader after it when the frame carries a
/// compact payload.
fn compact(flags: u8, body: &[u8]) -> Option<(u8, Reader<'_>)> {
    if flags & FLAG_CUSTOM_PAYLOAD == 0 {
        return None;
    }
    let mut reader = Reader::new(body);
    let tag = reader.u8()?;
    Some((tag, reader))
}

fn owned(bytes: Option<&[u8]>) -> Option<Vec<u8>> {
    bytes.map(<[u8]>::to_vec)
}

pub(super) fn parse_claim_due_body(
    reader: &mut Reader<'_>,
    invalid: &impl Fn() -> RequestError,
) -> Result<ClaimDue, RequestError> {
    let flow_type = owned(reader.bin()).ok_or_else(invalid)?;
    let state = reader
        .optional_bin()
        .map_err(|_| invalid())?
        .map(<[u8]>::to_vec);
    let worker = owned(reader.bin()).ok_or_else(invalid)?;
    let lease_ms = reader.i64().ok_or_else(invalid)?;
    let limit = reader.i64().ok_or_else(invalid)?;
    let block_ms = reader.i64().ok_or_else(invalid)?;
    let reclaim_expired = match reader.u8().ok_or_else(invalid)? {
        0 => false,
        1 => true,
        _ => return Err(invalid()),
    };
    let reclaim_ratio = reader.i64().ok_or_else(invalid)?;
    let priority = reader.i64().ok_or_else(invalid)?;
    let shape = match reader.u8().ok_or_else(invalid)? {
        1 => ClaimShape::Jobs,
        2 => ClaimShape::JobsState,
        3 => ClaimShape::JobsAttributes,
        4 => ClaimShape::JobsStateAttributes,
        _ => {
            return Err(RequestError::new(
                "ERR FLOW.CLAIM_DUE return mode is not supported by this server",
            ));
        }
    };
    let (partitions, prefer) = partitions(reader, invalid)?;
    Ok(ClaimDue {
        flow_type,
        state,
        worker,
        lease_ms,
        limit,
        block_ms: (block_ms >= 0).then_some(block_ms),
        reclaim_expired,
        reclaim_ratio,
        priority: (priority != i64::MIN).then_some(priority),
        shape,
        partitions,
        prefer,
    })
}

/// Parses a compact `FLOW.CLAIM_DUE` body.
///
/// # Errors
/// Refuses a typed body, another payload tag, a truncated or over-long body,
/// and unknown reply-shape, reclaim or partition-mode bytes.
pub fn claim_due(flags: u8, body: &[u8]) -> Result<ClaimDue, RequestError> {
    let invalid = || RequestError::new("ERR native compact FLOW.CLAIM_DUE payload is invalid");
    let Some((CLAIM_DUE_TAG, mut reader)) = compact(flags, body) else {
        return Err(RequestError::new(
            "ERR FLOW.CLAIM_DUE requires the compact request payload",
        ));
    };
    let parsed = parse_claim_due_body(&mut reader, &invalid)?;
    if !reader.is_empty() {
        return Err(invalid());
    }
    Ok(parsed)
}

fn partitions(
    reader: &mut Reader<'_>,
    invalid: &impl Fn() -> RequestError,
) -> Result<(Partitions, Option<Preferred>), RequestError> {
    let mode = reader.u8().ok_or_else(invalid)?;
    let partitions = match mode & !(PREFERS | PREFERS_STATES) {
        0 => Partitions::Any,
        1 => Partitions::One(owned(reader.bin()).ok_or_else(invalid)?),
        2 => Partitions::Many(names(reader).ok_or_else(invalid)?),
        _ => return Err(invalid()),
    };
    if mode & (PREFERS | PREFERS_STATES) == 0 {
        return Ok((partitions, None));
    }
    let window_ms = u64::try_from(reader.i64().ok_or_else(invalid)?).ok();
    let mut listed = |bit, option: &str, (raw, most)| {
        if mode & bit == 0 {
            return Ok(Vec::new());
        }
        prefer_names(reader, option, (raw, most), invalid)
    };
    let partitions_most = (claim::MAX_RAW_PREFER_PARTITIONS, Preference::MAX_PARTITIONS);
    let states_most = (claim::MAX_RAW_PREFER_STATES, Preference::MAX_STATES);
    let prefer = Preferred {
        window_ms,
        partitions: listed(PREFERS, "prefer_partitions", partitions_most)?,
        states: listed(PREFERS_STATES, "prefer_states", states_most)?,
    };
    Ok((partitions, Some(prefer)))
}

/// The names of `option`: `raw` at most before repeats go, of which a claim
/// prefers `most`.
fn prefer_names(
    reader: &mut Reader<'_>,
    option: &str,
    (raw, most): (usize, usize),
    invalid: &impl Fn() -> RequestError,
) -> Result<Vec<Vec<u8>>, RequestError> {
    let count = reader.count(MIN_NAME_BYTES).ok_or_else(invalid)?;
    if count > raw {
        return Err(RequestError::new(format!(
            "ERR flow {option} exceeds maximum {most}"
        )));
    }
    let mut names = Vec::with_capacity(count);
    for _ in 0..count {
        names.push(owned(reader.bin()).ok_or_else(invalid)?);
    }
    Ok(names)
}

fn names(reader: &mut Reader<'_>) -> Option<Vec<Vec<u8>>> {
    let count = reader.count(MIN_NAME_BYTES)?;
    let mut names = Vec::with_capacity(count);
    for _ in 0..count {
        names.push(owned(reader.bin())?);
    }
    Some(names)
}

/// Where a claim of `states` takes Flows from, and what of that first.
///
/// # Errors
/// The refusal of a preference the claim cannot have.
pub(crate) fn claim_scope(
    partitions: Partitions,
    states: &[Vec<u8>],
    prefer: Option<&Preferred>,
) -> Result<(claim::Scope, Option<Box<Preference>>), String> {
    let scope = match partitions {
        Partitions::Any => (None, false),
        Partitions::One(partition) => claim::scope_owned(partition),
        Partitions::Many(partitions) => (Some(partitions), false),
    };
    let prefer = match prefer {
        Some(prefer) => {
            let asked = claim::Asked {
                partitions: &prefer.partitions,
                states: &prefer.states,
                window_ms: prefer.window_ms,
            };
            claim::preference(&asked, &scope, states).map_err(|error| error.to_string())?
        }
        None => None,
    };
    Ok((scope, prefer))
}

/// Parses a compact `FLOW.COMPLETE_MANY` body.
///
/// # Errors
/// Refuses a typed body, another payload tag, a truncated or over-long body
/// and an unknown independence byte.
pub fn complete_many(flags: u8, body: &[u8]) -> Result<CompleteMany, RequestError> {
    let invalid = || RequestError::new("ERR native compact FLOW.COMPLETE_MANY payload is invalid");
    let (ok_on_success, mut reader) = match compact(flags, body) {
        Some((COMPLETE_MANY_TAG, reader)) => (false, reader),
        Some((COMPLETE_MANY_OK_TAG, reader)) => (true, reader),
        _ => {
            return Err(RequestError::new(
                "ERR FLOW.COMPLETE_MANY requires the compact request payload",
            ));
        }
    };
    let partition_key = reader
        .optional_bin()
        .map_err(|_| invalid())?
        .map(<[u8]>::to_vec);
    let now_ms = reader.i64().ok_or_else(invalid)?;
    // 0 default, 1 false, 2 true, 3 true and terminal-local-only, 4 false and
    // terminal-local-only.
    let (independent, terminal_local_only) = match reader.u8().ok_or_else(invalid)? {
        0 | 1 => (false, false),
        2 => (true, false),
        3 => (true, true),
        4 => (false, true),
        _ => return Err(invalid()),
    };
    let count = reader.count(MIN_COMPLETE_ITEM_BYTES).ok_or_else(invalid)?;
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        items.push(complete_item(&mut reader).ok_or_else(invalid)?);
    }
    if !reader.is_empty() {
        return Err(invalid());
    }
    Ok(CompleteMany {
        partition_key,
        now_ms,
        independent,
        terminal_local_only,
        ok_on_success,
        items,
    })
}

fn complete_item(reader: &mut Reader<'_>) -> Option<CompleteItem> {
    Some(CompleteItem {
        id: owned(reader.bin())?,
        partition_key: reader.optional_bin().ok()?.map(<[u8]>::to_vec),
        lease_token: owned(reader.bin())?,
        fencing_token: reader.i64()?,
    })
}

/// A compact `FLOW.COMPLETE_MANY` decoded directly into a packed batch.
pub(crate) struct DirectCompleteMany {
    pub(crate) independent: bool,
    pub(crate) ok_on_success: bool,
    pub(crate) completions: PackedCompleteFlows,
}

/// A compact `FLOW.COMPLETE_AND_CLAIM` decoded directly into packed
/// completions plus a claim specification (ADR-036).
pub(crate) struct DirectCompleteAndClaim {
    pub(crate) complete: DirectCompleteMany,
    pub(crate) claim: ClaimDue,
}

fn parse_complete_many_direct_body(
    reader: &mut Reader<'_>,
    ok_on_success: bool,
    body: &[u8],
    invalid: &impl Fn() -> RequestError,
) -> Result<DirectCompleteMany, RequestError> {
    let partition = reader.optional_span().map_err(|_| invalid())?;
    let _now_ms = reader.i64().ok_or_else(invalid)?;
    let independent = match reader.u8().ok_or_else(invalid)? {
        0 | 1 | 4 => false,
        2 | 3 => true,
        _ => return Err(invalid()),
    };
    let count = reader.count(MIN_COMPLETE_ITEM_BYTES).ok_or_else(invalid)?;
    let mut items = Vec::with_capacity(count);
    let mut negative_fence = false;
    for _ in 0..count {
        let id = reader.span().ok_or_else(invalid)?;
        let item_partition = reader.optional_span().map_err(|_| invalid())?;
        let lease_token = reader.span().ok_or_else(invalid)?;
        let fencing_token = reader.i64().ok_or_else(invalid)?;
        let fence = if let Ok(fence) = u64::try_from(fencing_token) {
            fence
        } else {
            negative_fence = true;
            0
        };
        if !negative_fence {
            items.push(PackedCompleteItem {
                id,
                partition: item_partition,
                lease_token,
                fence,
                result: None,
            });
        }
    }
    if negative_fence {
        return Err(RequestError::new(
            "ERR flow fencing_token must not be negative",
        ));
    }
    let data = Arc::from(body.get(..reader.offset()).unwrap_or_default());
    Ok(DirectCompleteMany {
        independent,
        ok_on_success,
        completions: PackedCompleteFlows {
            data,
            partition,
            items,
        },
    })
}

/// Decodes a compact `FLOW.COMPLETE_MANY` body directly into a single-slab
/// [`PackedCompleteFlows`], eliminating per-item `Vec<u8>` allocations.
pub(crate) fn complete_many_direct(
    flags: u8,
    body: &[u8],
) -> Result<DirectCompleteMany, RequestError> {
    let invalid = || RequestError::new("ERR native compact FLOW.COMPLETE_MANY payload is invalid");
    let (ok_on_success, mut reader) = match compact(flags, body) {
        Some((COMPLETE_MANY_TAG, reader)) => (false, reader),
        Some((COMPLETE_MANY_OK_TAG, reader)) => (true, reader),
        _ => {
            return Err(RequestError::new(
                "ERR FLOW.COMPLETE_MANY requires the compact request payload",
            ));
        }
    };
    let parsed = parse_complete_many_direct_body(&mut reader, ok_on_success, body, &invalid)?;
    if !reader.is_empty() {
        return Err(invalid());
    }
    Ok(parsed)
}

/// Decodes a compact `FLOW.COMPLETE_AND_CLAIM` body (tag `0x9F`, ADR-036):
/// `[0x9F][compact COMPLETE_MANY body][compact CLAIM_DUE body]`.
pub(crate) fn complete_and_claim_direct(
    flags: u8,
    body: &[u8],
) -> Result<DirectCompleteAndClaim, RequestError> {
    let invalid =
        || RequestError::new("ERR native compact FLOW.COMPLETE_AND_CLAIM payload is invalid");
    let Some((COMPLETE_AND_CLAIM_TAG, mut reader)) = compact(flags, body) else {
        return Err(RequestError::new(
            "ERR FLOW.COMPLETE_AND_CLAIM requires the compact request payload",
        ));
    };
    let ok_on_success = match reader.u8().ok_or_else(invalid)? {
        COMPLETE_MANY_TAG => false,
        COMPLETE_MANY_OK_TAG => true,
        _ => return Err(invalid()),
    };
    let complete = parse_complete_many_direct_body(&mut reader, ok_on_success, body, &invalid)?;
    if reader.u8().ok_or_else(invalid)? != CLAIM_DUE_TAG {
        return Err(invalid());
    }
    let claim = parse_claim_due_body(&mut reader, &invalid)?;
    if !reader.is_empty() {
        return Err(invalid());
    }
    Ok(DirectCompleteAndClaim { complete, claim })
}
