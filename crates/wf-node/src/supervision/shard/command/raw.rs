//! Direct exact-size encoders and flat round log buffer for fast-path
//! Create/Claim/Complete log records (ADR-032), avoiding intermediate
//! [`super::Logged`] structs and per-Flow `Vec<u8>` allocations on live shard
//! rounds.

use wf_application::commands::queue::Partition;

use super::{
    CLAIM, COMPLETE, CREATE, Logged, RECLAIM, Reader, bin, head, optional_bin, optional_u64,
};

fn write_create_raw(
    out: &mut Vec<u8>,
    now: u64,
    partition: &Partition,
    id: &[u8],
    (flow_type, state, run_at, priority): (&[u8], &[u8], Option<u64>, u8),
    payload: Option<&[u8]>,
) -> Option<u32> {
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
    let size_u32 = u32::try_from(size).ok()?;
    let start = out.len();
    out.reserve(size);
    out.push(CREATE);
    if head(out, now, partition, id).is_none()
        || bin(out, flow_type).is_none()
        || bin(out, state).is_none()
    {
        out.truncate(start);
        return None;
    }
    optional_u64(out, run_at);
    if optional_bin(out, payload).is_none() {
        out.truncate(start);
        return None;
    }
    out.push(priority);
    Some(size_u32)
}

fn write_claim_raw(
    out: &mut Vec<u8>,
    now: u64,
    partition: &Partition,
    id: &[u8],
    (expected_state, worker, token): (&[u8], &[u8], &[u8]),
    lease_ms: u64,
    reclaim: bool,
) -> Option<u32> {
    let part = partition.name();
    let size = 37_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(expected_state.len())?
        .checked_add(worker.len())?
        .checked_add(token.len())?;
    let size_u32 = u32::try_from(size).ok()?;
    let start = out.len();
    out.reserve(size);
    out.push(if reclaim { RECLAIM } else { CLAIM });
    if head(out, now, partition, id).is_none()
        || bin(out, expected_state).is_none()
        || bin(out, worker).is_none()
        || bin(out, token).is_none()
    {
        out.truncate(start);
        return None;
    }
    out.extend_from_slice(&lease_ms.to_be_bytes());
    Some(size_u32)
}

fn write_complete_raw(
    out: &mut Vec<u8>,
    now: u64,
    partition: &Partition,
    id: &[u8],
    token: &[u8],
    fence: u64,
    result: Option<&[u8]>,
) -> Option<u32> {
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
    let size_u32 = u32::try_from(size).ok()?;
    let start = out.len();
    out.reserve(size);
    out.push(COMPLETE);
    if head(out, now, partition, id).is_none() || bin(out, token).is_none() {
        out.truncate(start);
        return None;
    }
    out.extend_from_slice(&fence.to_be_bytes());
    if optional_bin(out, result).is_none() {
        out.truncate(start);
        return None;
    }
    Some(size_u32)
}

/// Encodes a fast-path `Create` log record directly into an exact-size buffer.
pub(crate) fn encode_create_raw(
    now: u64,
    partition: &Partition,
    id: &[u8],
    shape: (&[u8], &[u8], Option<u64>, u8),
    payload: Option<&[u8]>,
) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    write_create_raw(&mut out, now, partition, id, shape, payload)?;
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
    write_claim_raw(&mut out, now, partition, id, fields, lease_ms, reclaim)?;
    Some(out)
}

/// Encodes a fast-path `Complete` log record into an exact-size buffer.
pub(crate) fn encode_complete_raw(
    now: u64,
    partition: &Partition,
    id: &[u8],
    token: &[u8],
    fence: u64,
    result: Option<&[u8]>,
) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    write_complete_raw(&mut out, now, partition, id, token, fence, result)?;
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

/// Accumulated WAL records for one shard round: pure fast-path rounds pack
/// every record into a single contiguous byte buffer (`raw_bytes` + `raw_lens`)
/// for `GroupLog::append_packed_batch`, while mixed rounds flush to `other` to
/// preserve exact in-round ordering.
#[derive(Default)]
pub(crate) struct RoundLog {
    pub(crate) raw_bytes: Vec<u8>,
    pub(crate) raw_lens: Vec<u32>,
    pub(crate) raw_has_create: bool,
    pub(crate) other: Vec<Logged>,
}

impl RoundLog {
    /// Pre-sizes the packed raw slab buffers when empty and no non-raw record
    /// has been logged yet in this round.
    pub(crate) fn reserve_raw(&mut self, bytes: usize, lens: usize) {
        if self.other.is_empty() && self.raw_bytes.capacity() == 0 {
            self.raw_bytes.reserve(bytes);
            self.raw_lens.reserve(lens);
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.raw_lens.is_empty() && self.other.is_empty()
    }

    /// Resets the buffer for the next round, keeping modest capacities warm.
    pub(crate) fn reset(&mut self) {
        self.raw_bytes.clear();
        if self.raw_bytes.capacity() > 65_536 {
            self.raw_bytes.shrink_to(8_192);
        }
        self.raw_lens.clear();
        if self.raw_lens.capacity() > 4_096 {
            self.raw_lens.shrink_to(256);
        }
        self.raw_has_create = false;
        self.other.clear();
        if self.other.capacity() > 4_096 {
            self.other.shrink_to(256);
        }
    }

    fn flush_raw_to_other(&mut self) {
        if self.raw_lens.is_empty() {
            return;
        }
        let mut cursor = self.raw_bytes.as_slice();
        for &len in &self.raw_lens {
            let Ok(len) = usize::try_from(len) else {
                break;
            };
            let Some((record, rest)) = cursor.split_at_checked(len) else {
                break;
            };
            self.other.push(Logged::Raw(record.to_vec()));
            cursor = rest;
        }
        self.raw_bytes.clear();
        self.raw_lens.clear();
        self.raw_has_create = false;
    }

    /// Appends a [`Logged`] change, packing raw records into the contiguous
    /// slab while no non-raw change has appeared in this round.
    pub(crate) fn push(&mut self, change: Logged) {
        if self.other.is_empty()
            && let Logged::Raw(ref bytes) = change
            && let Ok(len) = u32::try_from(bytes.len())
        {
            if raw_is_create(bytes) {
                self.raw_has_create = true;
            }
            self.raw_bytes.extend_from_slice(bytes);
            self.raw_lens.push(len);
            return;
        }
        self.flush_raw_to_other();
        self.other.push(change);
    }

    pub(crate) fn extend(&mut self, changes: impl IntoIterator<Item = Logged>) {
        for change in changes {
            self.push(change);
        }
    }

    /// Encodes a fast-path `Create` directly into this round's flat slab.
    pub(crate) fn push_create_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        shape: (&[u8], &[u8], Option<u64>, u8),
        payload: Option<&[u8]>,
    ) {
        if self.other.is_empty() {
            if let Some(len) =
                write_create_raw(&mut self.raw_bytes, now, partition, id, shape, payload)
            {
                self.raw_lens.push(len);
                self.raw_has_create = true;
            }
            return;
        }
        if let Some(bytes) = encode_create_raw(now, partition, id, shape, payload) {
            self.other.push(Logged::Raw(bytes));
        }
    }

    /// Encodes a fast-path `Claim`/`Reclaim` directly into this round's flat slab.
    pub(crate) fn push_claim_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        fields: (&[u8], &[u8], &[u8]),
        lease_ms: u64,
        reclaim: bool,
    ) {
        if self.other.is_empty() {
            if let Some(len) = write_claim_raw(
                &mut self.raw_bytes,
                now,
                partition,
                id,
                fields,
                lease_ms,
                reclaim,
            ) {
                self.raw_lens.push(len);
            }
            return;
        }
        if let Some(bytes) = encode_claim_raw(now, partition, id, fields, lease_ms, reclaim) {
            self.other.push(Logged::Raw(bytes));
        }
    }

    /// Encodes a fast-path `Complete` directly into this round's flat slab.
    pub(crate) fn push_complete_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        token: &[u8],
        fence: u64,
        result: Option<&[u8]>,
    ) {
        if self.other.is_empty() {
            if let Some(len) = write_complete_raw(
                &mut self.raw_bytes,
                now,
                partition,
                id,
                token,
                fence,
                result,
            ) {
                self.raw_lens.push(len);
            }
            return;
        }
        if let Some(bytes) = encode_complete_raw(now, partition, id, token, fence, result) {
            self.other.push(Logged::Raw(bytes));
        }
    }

    /// Whether any record in this round created or put a Flow.
    pub(crate) fn has_create(&self) -> bool {
        self.raw_has_create
            || self.other.iter().any(|change| match change {
                Logged::Create { .. } | Logged::Put { .. } => true,
                Logged::Raw(bytes) => raw_is_create(bytes),
                _ => false,
            })
    }

    /// Iterates borrowed slices of all packed raw records in this round.
    pub(crate) fn raw_slices(&self) -> impl Iterator<Item = &[u8]> {
        let mut cursor = self.raw_bytes.as_slice();
        self.raw_lens.iter().filter_map(move |&len| {
            let len = usize::try_from(len).ok()?;
            let (slice, rest) = cursor.split_at_checked(len)?;
            cursor = rest;
            Some(slice)
        })
    }
}
