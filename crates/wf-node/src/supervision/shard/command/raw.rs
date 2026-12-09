//! Direct exact-size encoders and inline length-framed flat round log buffer
//! (`[u32_be len][record_bytes]...`) for fast-path Create/Claim/Complete log
//! records (ADR-032), matching both `GroupLog` v3 block payloads and Raft
//! proposal bodies without intermediate [`super::Logged`] structs, `raw_lens`
//! vectors, or per-record copies.

use wf_application::commands::queue::Partition;

use super::{
    CLAIM, COMPLETE, CREATE, Logged, RECLAIM, Reader, bin, head, optional_bin, optional_u64,
};

fn begin_record(out: &mut Vec<u8>, framed: bool, size: usize) -> Option<usize> {
    let size_u32 = u32::try_from(size).ok()?;
    let start = out.len();
    out.reserve(if framed { size.checked_add(4)? } else { size });
    if framed {
        out.extend_from_slice(&size_u32.to_be_bytes());
    }
    Some(start)
}

fn write_create_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, partition, id): (u64, &Partition, &[u8]),
    (flow_type, state, run_at, priority): (&[u8], &[u8], Option<u64>, u8),
    payload: Option<&[u8]>,
) -> Option<()> {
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
    let start = begin_record(out, framed, size)?;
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
    Some(())
}

fn write_claim_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, partition, id): (u64, &Partition, &[u8]),
    (expected_state, worker, token): (&[u8], &[u8], &[u8]),
    lease_ms: u64,
    reclaim: bool,
) -> Option<()> {
    let part = partition.name();
    let size = 37_usize
        .checked_add(part.len())?
        .checked_add(id.len())?
        .checked_add(expected_state.len())?
        .checked_add(worker.len())?
        .checked_add(token.len())?;
    let start = begin_record(out, framed, size)?;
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
    Some(())
}

fn write_complete_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, partition, id): (u64, &Partition, &[u8]),
    token: &[u8],
    fence: u64,
    result: Option<&[u8]>,
) -> Option<()> {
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
    let start = begin_record(out, framed, size)?;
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
    Some(())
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

/// Accumulated WAL records for one shard round: pure fast-path rounds pack
/// every record directly as `[u32_be len][record_bytes]...` in `raw_bytes`
/// for `GroupLog::append_framed_batch` and zero-copy Raft proposals, while
/// mixed rounds flush to `other` to preserve exact in-round ordering.
#[derive(Default)]
pub(crate) struct RoundLog {
    pub(crate) raw_bytes: Vec<u8>,
    pub(crate) raw_count: usize,
    pub(crate) raw_has_create: bool,
    pub(crate) other: Vec<Logged>,
}

impl RoundLog {
    /// Pre-sizes the framed raw slab buffer when empty and no non-raw record
    /// has been logged yet in this round.
    pub(crate) fn reserve_raw(&mut self, bytes: usize) {
        if self.other.is_empty() && self.raw_bytes.capacity() == 0 {
            self.raw_bytes.reserve(bytes);
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.raw_count == 0 && self.other.is_empty()
    }

    /// Resets the buffer for the next round, keeping modest capacities warm.
    pub(crate) fn reset(&mut self) {
        self.raw_bytes.clear();
        if self.raw_bytes.capacity() > 65_536 {
            self.raw_bytes.shrink_to(8_192);
        }
        self.raw_count = 0;
        self.raw_has_create = false;
        self.other.clear();
        if self.other.capacity() > 4_096 {
            self.other.shrink_to(256);
        }
    }

    fn flush_raw_to_other(&mut self) {
        if self.raw_count == 0 {
            return;
        }
        let mut cursor = self.raw_bytes.as_slice();
        while let Some((prefix, tail)) = cursor.split_first_chunk::<4>() {
            let Ok(len) = usize::try_from(u32::from_be_bytes(*prefix)) else {
                break;
            };
            let Some((record, rest)) = tail.split_at_checked(len) else {
                break;
            };
            self.other.push(Logged::Raw(record.to_vec()));
            cursor = rest;
        }
        self.raw_bytes.clear();
        self.raw_count = 0;
        self.raw_has_create = false;
    }

    /// Appends a [`Logged`] change, framing raw records into the contiguous
    /// slab while no non-raw change has appeared in this round.
    pub(crate) fn push(&mut self, change: Logged) {
        if self.other.is_empty()
            && let Logged::Raw(ref bytes) = change
            && let Ok(len) = u32::try_from(bytes.len())
        {
            if raw_is_create(bytes) {
                self.raw_has_create = true;
            }
            self.raw_bytes.reserve(bytes.len().saturating_add(4));
            self.raw_bytes.extend_from_slice(&len.to_be_bytes());
            self.raw_bytes.extend_from_slice(bytes);
            self.raw_count = self.raw_count.saturating_add(1);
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

    /// Encodes a fast-path `Create` directly into this round's framed slab.
    pub(crate) fn push_create_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        shape: (&[u8], &[u8], Option<u64>, u8),
        payload: Option<&[u8]>,
    ) {
        if self.other.is_empty() {
            let wrote = write_create_raw(
                (&mut self.raw_bytes, true),
                (now, partition, id),
                shape,
                payload,
            );
            if wrote.is_some() {
                self.raw_count = self.raw_count.saturating_add(1);
                self.raw_has_create = true;
            }
            return;
        }
        if let Some(bytes) = encode_create_raw(now, partition, id, shape, payload) {
            self.other.push(Logged::Raw(bytes));
        }
    }

    /// Encodes a fast-path `Claim`/`Reclaim` directly into this round's framed slab.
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
            let wrote = write_claim_raw(
                (&mut self.raw_bytes, true),
                (now, partition, id),
                fields,
                lease_ms,
                reclaim,
            );
            if wrote.is_some() {
                self.raw_count = self.raw_count.saturating_add(1);
            }
            return;
        }
        if let Some(bytes) = encode_claim_raw(now, partition, id, fields, lease_ms, reclaim) {
            self.other.push(Logged::Raw(bytes));
        }
    }

    /// Encodes a fast-path `Complete` directly into this round's framed slab.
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
            let wrote = write_complete_raw(
                (&mut self.raw_bytes, true),
                (now, partition, id),
                token,
                fence,
                result,
            );
            if wrote.is_some() {
                self.raw_count = self.raw_count.saturating_add(1);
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

    /// Iterates borrowed slices of all framed raw records in this round.
    pub(crate) fn raw_slices(&self) -> impl Iterator<Item = &[u8]> {
        let mut cursor = self.raw_bytes.as_slice();
        std::iter::from_fn(move || {
            let (prefix, tail) = cursor.split_first_chunk::<4>()?;
            let len = usize::try_from(u32::from_be_bytes(*prefix)).ok()?;
            let (slice, rest) = tail.split_at_checked(len)?;
            cursor = rest;
            Some(slice)
        })
    }
}
