//! Direct exact-size encoders and inline length-framed flat round log buffer
//! (`[u32_be len][record_bytes]...`) for fast-path Create/Claim/Complete log
//! records (ADR-032).

use wf_application::commands::queue::Partition;

use super::{CLAIM, COMPLETE, CREATE, RECLAIM, Reader, START_AND_CLAIM};

#[inline]
pub(super) fn write_len_bytes(out: &mut Vec<u8>, len: u32, bytes: &[u8]) {
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
}

pub(super) type CheckedOptBin<'a> = (usize, Option<(u32, &'a [u8])>);

#[inline]
pub(super) fn checked_opt_bin(bytes: Option<&[u8]>) -> Option<CheckedOptBin<'_>> {
    let Some(bytes) = bytes else {
        return Some((1, None));
    };
    Some((
        bytes.len().checked_add(5)?,
        Some((u32::try_from(bytes.len()).ok()?, bytes)),
    ))
}

#[inline]
pub(super) fn write_head(
    out: &mut Vec<u8>,
    (framed, size): (bool, usize),
    (tag, now): (u8, u64),
    (part, id): (&[u8], &[u8]),
) -> Option<()> {
    let size_u32 = u32::try_from(size).ok()?;
    let part_len = u32::try_from(part.len()).ok()?;
    let id_len = u32::try_from(id.len()).ok()?;
    out.reserve(if framed { size.checked_add(4)? } else { size });
    let [n0, n1, n2, n3, n4, n5, n6, n7] = now.to_be_bytes();
    let [p0, p1, p2, p3] = part_len.to_be_bytes();
    if framed {
        let [s0, s1, s2, s3] = size_u32.to_be_bytes();
        out.extend_from_slice(&[
            s0, s1, s2, s3, tag, n0, n1, n2, n3, n4, n5, n6, n7, p0, p1, p2, p3,
        ]);
    } else {
        out.extend_from_slice(&[tag, n0, n1, n2, n3, n4, n5, n6, n7, p0, p1, p2, p3]);
    }
    out.extend_from_slice(part);
    write_len_bytes(out, id_len, id);
    Some(())
}

pub(super) fn write_create_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, partition, id): (u64, &Partition, &[u8]),
    (flow_type, state, run_at, priority): (&[u8], &[u8], Option<u64>, u8),
    payload: Option<&[u8]>,
) -> Option<()> {
    let part = partition.name();
    let type_len = u32::try_from(flow_type.len()).ok()?;
    let state_len = u32::try_from(state.len()).ok()?;
    let opt_run = if run_at.is_some() { 9_usize } else { 1 };
    let (opt_payload, checked_payload) = checked_opt_bin(payload)?;
    let size = 26_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(flow_type.len())?
        .checked_add(state.len())?
        .checked_add(opt_run)?
        .checked_add(opt_payload)?;
    write_head(out, (framed, size), (CREATE, now), (part, id))?;
    write_len_bytes(out, type_len, flow_type);
    write_len_bytes(out, state_len, state);
    match run_at {
        None => out.push(0),
        Some(at) => {
            let [a0, a1, a2, a3, a4, a5, a6, a7] = at.to_be_bytes();
            out.extend_from_slice(&[1, a0, a1, a2, a3, a4, a5, a6, a7]);
        }
    }
    match checked_payload {
        None => out.extend_from_slice(&[0, priority]),
        Some((len, bytes)) => {
            let [l0, l1, l2, l3] = len.to_be_bytes();
            out.extend_from_slice(&[1, l0, l1, l2, l3]);
            out.extend_from_slice(bytes);
            out.push(priority);
        }
    }
    Some(())
}

pub(super) fn write_claim_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, partition, id): (u64, &Partition, &[u8]),
    (expected_state, worker, token): (&[u8], &[u8], &[u8]),
    lease_ms: u64,
    reclaim: bool,
) -> Option<()> {
    let part = partition.name();
    let state_len = u32::try_from(expected_state.len()).ok()?;
    let worker_len = u32::try_from(worker.len()).ok()?;
    let token_len = u32::try_from(token.len()).ok()?;
    let size = 37_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(expected_state.len())?
        .checked_add(worker.len())?
        .checked_add(token.len())?;
    let tag = if reclaim { RECLAIM } else { CLAIM };
    write_head(out, (framed, size), (tag, now), (part, id))?;
    write_len_bytes(out, state_len, expected_state);
    write_len_bytes(out, worker_len, worker);
    write_len_bytes(out, token_len, token);
    out.extend_from_slice(&lease_ms.to_be_bytes());
    Some(())
}

pub(super) fn write_complete_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, partition, id): (u64, &Partition, &[u8]),
    token: &[u8],
    fence: u64,
    result: Option<&[u8]>,
) -> Option<()> {
    let part = partition.name();
    let token_len = u32::try_from(token.len()).ok()?;
    let (opt_result, checked_result) = checked_opt_bin(result)?;
    let size = 29_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(token.len())?
        .checked_add(opt_result)?;
    write_head(out, (framed, size), (COMPLETE, now), (part, id))?;
    write_len_bytes(out, token_len, token);
    let [f0, f1, f2, f3, f4, f5, f6, f7] = fence.to_be_bytes();
    match checked_result {
        None => out.extend_from_slice(&[f0, f1, f2, f3, f4, f5, f6, f7, 0]),
        Some((res_len, bytes)) => {
            let [r0, r1, r2, r3] = res_len.to_be_bytes();
            out.extend_from_slice(&[f0, f1, f2, f3, f4, f5, f6, f7, 1, r0, r1, r2, r3]);
            out.extend_from_slice(bytes);
        }
    }
    Some(())
}

pub(super) fn write_start_and_claim_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, partition, id): (u64, &Partition, &[u8]),
    (flow_type, state, worker): (&[u8], &[u8], &[u8]),
    (lease_ms, priority): (u64, u8),
    payload: Option<&[u8]>,
) -> Option<()> {
    let part = partition.name();
    let type_len = u32::try_from(flow_type.len()).ok()?;
    let state_len = u32::try_from(state.len()).ok()?;
    let worker_len = u32::try_from(worker.len()).ok()?;
    let (opt_payload, checked_payload) = checked_opt_bin(payload)?;
    let size = 38_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(flow_type.len())?
        .checked_add(state.len())?
        .checked_add(worker.len())?
        .checked_add(opt_payload)?;
    write_head(out, (framed, size), (START_AND_CLAIM, now), (part, id))?;
    write_len_bytes(out, type_len, flow_type);
    write_len_bytes(out, state_len, state);
    write_len_bytes(out, worker_len, worker);
    out.extend_from_slice(&lease_ms.to_be_bytes());
    match checked_payload {
        None => out.extend_from_slice(&[0, priority]),
        Some((len, bytes)) => {
            let [l0, l1, l2, l3] = len.to_be_bytes();
            out.extend_from_slice(&[1, l0, l1, l2, l3]);
            out.extend_from_slice(bytes);
            out.push(priority);
        }
    }
    Some(())
}

/// Encodes a fast-path `Create` log record directly into an exact-size buffer.
#[cfg(test)]
pub(crate) fn encode_create_raw(
    now: u64,
    partition: &Partition,
    id: &[u8],
    shape: (&[u8], &[u8], Option<u64>, u8),
    payload: Option<&[u8]>,
) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    write_create_raw((&mut out, false), (now, partition, id), shape, payload)?;
    Some(out)
}

/// Encodes a fast-path `Claim`/`Reclaim` log record into an exact-size buffer.
pub(crate) fn encode_claim_raw(
    now: u64,
    partition: &Partition,
    id: &[u8],
    fields: (&[u8], &[u8], &[u8]),
    lease_ms: u64,
    reclaim: bool,
) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    write_claim_raw(
        (&mut out, false),
        (now, partition, id),
        fields,
        lease_ms,
        reclaim,
    )?;
    Some(out)
}

/// Encodes a fast-path `Complete` log record into an exact-size buffer.
#[cfg(test)]
pub(crate) fn encode_complete_raw(
    now: u64,
    partition: &Partition,
    id: &[u8],
    token: &[u8],
    fence: u64,
    result: Option<&[u8]>,
) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    write_complete_raw(
        (&mut out, false),
        (now, partition, id),
        token,
        fence,
        result,
    )?;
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
