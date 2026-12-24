//! Zero-allocation structural validator of what [`super::read`] reads
//! (ADR-013/016), a block at a time (ADR-054).
//!
//! Enforces every structural, bounds, tag, UTF-8, nesting-depth, and domain
//! invariant that decoding checks via `restore_record`, `meta::decode`, and
//! `history::decode`, without allocating `WorkflowRecord`, `FlowMeta`,
//! `HistoryEvent`, or section `Vec`s while a snapshot is written.

mod meta;
#[cfg(test)]
mod tests;

use wf_domain::history::EventKind;
use wf_domain::workflow::MAX_EXACT_MILLIS;
use wf_domain::workflow::admission::MAX_INLINE_BYTES;
use wf_types::bounds::MAX_RECORD_ID_BYTES;

use super::super::command::{Malformed, Reader};
use super::super::state::events::kind_of;
use super::{KINDS, listed, values};

/// Borrows an optional length-prefixed binary without allocating.
#[inline]
pub(super) fn optional_bin_slice<'a>(
    reader: &mut Reader<'a>,
) -> Result<Option<&'a [u8]>, Malformed> {
    match reader.u8()? {
        0 => Ok(None),
        1 => reader.bin().map(Some),
        _ => Err(Malformed),
    }
}

type Check = fn(&mut Reader<'_>) -> Result<(), Malformed>;

/// The sections of an image, each a count and that many of these items.
const SECTIONS: [Check; 7] = [
    validate_record,
    validate_shared,
    validate_policy,
    validate_governed,
    listed::validate_gone,
    validate_holding,
    validate_kept,
];

/// The section before whose count is the earliest removal scheduled.
const GONE: usize = 4;

/// Checks an image as its blocks come (ADR-054), each of whole items.
#[derive(Default)]
pub(crate) struct Checker {
    /// The sections begun.
    begun: usize,
    /// The items left of the last of them.
    left: u64,
}

impl Checker {
    /// Whether the image may go on with `block`, without allocating.
    pub(crate) fn block(&mut self, block: &[u8]) -> bool {
        let mut reader = Reader(block);
        while !reader.0.is_empty() {
            if self.next(&mut reader).is_err() {
                return false;
            }
        }
        true
    }

    /// Whether the blocks checked are an image: that every section is there
    /// and has the items it counts, as [`super::read`] reads them.
    pub(crate) const fn whole(&self) -> bool {
        self.begun == SECTIONS.len() && self.left == 0
    }

    /// Checks an item, or a section's count.
    fn next(&mut self, reader: &mut Reader<'_>) -> Result<(), Malformed> {
        if let Some(left) = self.left.checked_sub(1) {
            let last = self.begun.checked_sub(1).ok_or(Malformed)?;
            SECTIONS.get(last).ok_or(Malformed)?(reader)?;
            self.left = left;
            return Ok(());
        }
        if self.begun >= SECTIONS.len() {
            return Err(Malformed);
        }
        if self.begun == GONE {
            reader.take(8)?;
        }
        self.begun = self.begun.saturating_add(1);
        self.left = reader.u64()?;
        Ok(())
    }
}

/// Validates a cold-file Flow image
/// (`[u32 record_len][record][u32 count][u32 last_start][packed history]`)
/// without heap allocation; returns `true` iff decoding its record and packed
/// history framing would succeed.
pub(crate) fn validate_cold_image(bytes: &[u8]) -> bool {
    validate_cold_inner(bytes).is_ok()
}

fn validate_cold_inner(bytes: &[u8]) -> Result<(), Malformed> {
    let (length, rest) = bytes.split_first_chunk::<4>().ok_or(Malformed)?;
    let length = usize::try_from(u32::from_be_bytes(*length)).map_err(|_| Malformed)?;
    let (record, rest) = rest.split_at_checked(length).ok_or(Malformed)?;
    let (count, rest) = rest.split_first_chunk::<4>().ok_or(Malformed)?;
    let (last, packed) = rest.split_first_chunk::<4>().ok_or(Malformed)?;
    let count = u32::from_be_bytes(*count);
    let last = u32::from_be_bytes(*last);
    let fits = usize::try_from(last)
        .is_ok_and(|start| start < packed.len() || (packed.is_empty() && start == 0));
    if !fits || (count > 0) == packed.is_empty() {
        return Err(Malformed);
    }
    let mut reader = Reader(record);
    validate_record(&mut reader)?;
    if reader.0.is_empty() {
        Ok(())
    } else {
        Err(Malformed)
    }
}

fn validate_record(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    let _partition = reader.bin()?;
    let id = reader.bin()?;
    if id.is_empty() || id.len() > MAX_RECORD_ID_BYTES {
        return Err(Malformed);
    }
    let _priority = reader.u8()?;
    let workflow_type = reader.bin()?;
    let state = reader.bin()?;
    if workflow_type.is_empty() || state.is_empty() {
        return Err(Malformed);
    }
    let version = reader.u64()?;
    let fence = reader.u64()?;
    let _attempts = reader.u64()?;
    let created_at = reader.u64()?;
    let updated_at = reader.u64()?;
    if created_at > MAX_EXACT_MILLIS || updated_at > MAX_EXACT_MILLIS {
        return Err(Malformed);
    }
    let next_run_at = reader.optional_u64()?;
    let run_state = optional_bin_slice(reader)?;
    if run_state.is_some_and(<[u8]>::is_empty) {
        return Err(Malformed);
    }
    let lease = match reader.u8()? {
        0 => None,
        1 => {
            let worker = reader.bin()?;
            let token = reader.bin()?;
            let deadline = reader.u64()?;
            if worker.is_empty() || token.is_empty() || deadline > MAX_EXACT_MILLIS {
                return Err(Malformed);
            }
            Some((worker.len(), token.len(), deadline))
        }
        _ => return Err(Malformed),
    };
    let payload_len = values::validate(reader)?;
    let result_len = values::validate(reader)?;
    let error_len = values::validate(reader)?;
    let latest_kind = *KINDS.get(usize::from(reader.u8()?)).ok_or(Malformed)?;
    let latest_version = reader.u64()?;
    let latest_fence = reader.u64()?;
    let is_terminal = matches!(state, b"completed" | b"failed" | b"cancelled");
    if version == 0
        || latest_version != version
        || latest_fence != fence
        || (state != b"running" && lease.is_some())
        || (is_terminal && next_run_at.is_some() && latest_kind != EventKind::Created)
        || lease.is_some_and(|(_, _, deadline)| next_run_at != Some(deadline))
    {
        return Err(Malformed);
    }
    let mut total = id.len();
    for length in [
        Some(workflow_type.len()),
        Some(state.len()),
        run_state.map(<[u8]>::len),
        payload_len,
        result_len,
        error_len,
        lease.map(|(worker, _, _)| worker),
        lease.map(|(_, token, _)| token),
    ]
    .into_iter()
    .flatten()
    {
        if length > MAX_INLINE_BYTES {
            return Err(Malformed);
        }
        total = total.checked_add(length).ok_or(Malformed)?;
    }
    match reader.u8()? {
        0 => {}
        1 => meta::validate(reader)?,
        _ => return Err(Malformed),
    }
    match reader.u8()? {
        0 => {}
        1 => validate_history(reader)?,
        _ => return Err(Malformed),
    }
    Ok(())
}

fn validate_history(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    let count = u32::from_be_bytes(reader.array()?);
    for _ in 0..count {
        let _kind = kind_of(reader.u8()?).ok_or(Malformed)?;
        // `at` and `version`.
        reader.take(16)?;
        reader.bin()?;
        // `fence` and `attempts`.
        reader.take(16)?;
        match reader.u8()? {
            0 => {}
            1 => {
                reader.bin()?;
                reader.take(8)?;
            }
            _ => return Err(Malformed),
        }
        reader.optional_u64()?;
        reader.u8()?;
        reader.optional_u64()?;
        reader.optional_u64()?;
        reader.optional_u64()?;
        match reader.u8()? {
            0 => {}
            1 => validate_retry(reader)?,
            _ => return Err(Malformed),
        }
        for _ in 0..7 {
            optional_bin_slice(reader)?;
        }
    }
    Ok(())
}

fn validate_retry(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    match reader.u8()? {
        0 | 1 => {}
        _ => return Err(Malformed),
    }
    reader.bin()?;
    reader.optional_u64()?;
    // `max_retries` (u16).
    reader.take(2)?;
    if reader.u8()? >= 4 {
        return Err(Malformed);
    }
    // `base_ms` (8) + `max_ms` (8) + `jitter_pct` (1).
    reader.take(17)?;
    reader.bin()?;
    Ok(())
}

fn validate_shared(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    reader.bin()?;
    reader.bin()?;
    reader.bin()?;
    reader.optional_u64().map(drop)
}

fn validate_policy(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    reader.bin()?;
    reader.take(8)?;
    reader.bin().map(drop)
}

fn validate_governed(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    reader.u8()?;
    reader.bin()?;
    reader.bin().map(drop)
}

fn validate_holding(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    reader.bin()?;
    reader.bin()?;
    let refs = reader.u64()?;
    for _ in 0..refs {
        reader.bin()?;
    }
    Ok(())
}

fn validate_kept(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    reader.bin()?;
    reader.bin()?;
    reader.u8()?;
    reader.bin()?;
    // `version` (8) + `file` (8) + `offset` (8) + `length` (4).
    reader.take(28).map(drop)
}
