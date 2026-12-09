//! Direct exact-size encoders for fast-path Create/Claim/Complete log records
//! (ADR-032), avoiding intermediate [`super::Logged`] structs and field clones
//! on live shard rounds.

use wf_application::commands::queue::Partition;

use super::{CLAIM, COMPLETE, CREATE, RECLAIM, Reader, bin, head, optional_bin, optional_u64};

/// Encodes a fast-path `Create` log record directly into an exact-size buffer
/// (ADR-032) without constructing `Logged::Create`.
pub(crate) fn encode_create_raw(
    now: u64,
    partition: &Partition,
    id: &[u8],
    (flow_type, state, run_at, priority): (&[u8], &[u8], Option<u64>, u8),
    payload: Option<&[u8]>,
) -> Option<Vec<u8>> {
    let part = partition.name();
    let opt_run = if run_at.is_some() { 9_usize } else { 1 };
    let opt_payload = match payload {
        None => 1_usize,
        Some(bytes) => bytes.len().checked_add(5)?,
    };
    let size = 26_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(flow_type.len())?
        .checked_add(state.len())?
        .checked_add(opt_run)?
        .checked_add(opt_payload)?;
    let mut out = Vec::with_capacity(size);
    out.push(CREATE);
    head(&mut out, now, partition, id)?;
    bin(&mut out, flow_type)?;
    bin(&mut out, state)?;
    optional_u64(&mut out, run_at);
    optional_bin(&mut out, payload)?;
    out.push(priority);
    Some(out)
}

/// Encodes a fast-path `Claim`/`Reclaim` log record directly into an
/// exact-size buffer without constructing `Logged::Claim`.
pub(crate) fn encode_claim_raw(
    now: u64,
    partition: &Partition,
    id: &[u8],
    (expected_state, worker, token): (&[u8], &[u8], &[u8]),
    lease_ms: u64,
    reclaim: bool,
) -> Option<Vec<u8>> {
    let part = partition.name();
    let size = 37_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(expected_state.len())?
        .checked_add(worker.len())?
        .checked_add(token.len())?;
    let mut out = Vec::with_capacity(size);
    out.push(if reclaim { RECLAIM } else { CLAIM });
    head(&mut out, now, partition, id)?;
    bin(&mut out, expected_state)?;
    bin(&mut out, worker)?;
    bin(&mut out, token)?;
    out.extend_from_slice(&lease_ms.to_be_bytes());
    Some(out)
}

/// Encodes a fast-path `Complete` log record directly into an exact-size
/// buffer without constructing `Logged::Complete`.
pub(crate) fn encode_complete_raw(
    now: u64,
    partition: &Partition,
    id: &[u8],
    token: &[u8],
    fence: u64,
    result: Option<&[u8]>,
) -> Option<Vec<u8>> {
    let part = partition.name();
    let opt_result = match result {
        None => 1_usize,
        Some(bytes) => bytes.len().checked_add(5)?,
    };
    let size = 29_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(token.len())?
        .checked_add(opt_result)?;
    let mut out = Vec::with_capacity(size);
    out.push(COMPLETE);
    head(&mut out, now, partition, id)?;
    bin(&mut out, token)?;
    out.extend_from_slice(&fence.to_be_bytes());
    optional_bin(&mut out, result)?;
    Some(out)
}

/// Whether raw encoded bytes are a `Create` log record.
pub(crate) fn raw_is_create(bytes: &[u8]) -> bool {
    bytes.first() == Some(&CREATE)
}

/// Reads `(flow_type, state, priority)` from a raw `Create` record for parked
/// claim wakeups without decoding the full record.
pub(crate) fn raw_create_arrival(bytes: &[u8]) -> Option<(Vec<u8>, Vec<u8>, u8)> {
    let mut reader = Reader(bytes);
    if reader.u8().ok()? != CREATE {
        return None;
    }
    reader.u64().ok()?;
    reader.bin().ok()?;
    reader.bin().ok()?;
    let flow_type = reader.bin().ok()?.to_vec();
    let state = reader.bin().ok()?.to_vec();
    reader.optional_u64().ok()?;
    if reader.u8().ok()? == 1 {
        reader.bin().ok()?;
    }
    let priority = reader.u8().ok()?;
    Some((flow_type, state, priority))
}
