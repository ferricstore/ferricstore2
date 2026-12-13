//! Proposal framing helpers for replicated shard rounds (`[u32_be len][record]...`).

use super::command::{self, Logged};

/// A round's records as one proposal prefixed with `prefix` (empty for none):
/// each a `u32` length and its bytes.
pub(super) fn proposal_with_prefix(prefix: &[u8], logged: &[Logged]) -> Option<Vec<u8>> {
    if logged.is_empty() {
        return Some(Vec::new());
    }
    if !logged
        .iter()
        .any(|change| matches!(change, Logged::Put { .. }))
    {
        return proposal_direct(prefix, logged);
    }
    let records = command::records(logged, usize::MAX)?;
    let size = records.iter().try_fold(prefix.len(), |total, record| {
        total.checked_add(record.len().checked_add(4)?)
    })?;
    // In a buffer of its exact size, as each record is (ADR-032).
    let mut body = Vec::with_capacity(size);
    body.extend_from_slice(prefix);
    for record in records {
        body.extend_from_slice(&u32::try_from(record.len()).ok()?.to_be_bytes());
        body.extend_from_slice(&record);
    }
    Some(body)
}

/// A round's records as one proposal: each a `u32` length and its bytes;
/// empty for a round without changes.
pub(crate) fn proposal(logged: &[Logged]) -> Option<Vec<u8>> {
    proposal_with_prefix(&[], logged)
}

/// Writes non-`Put` changes directly into one exact-size proposal buffer
/// without allocating intermediate per-record `Vec<u8>`s.
fn proposal_direct(prefix: &[u8], logged: &[Logged]) -> Option<Vec<u8>> {
    let size = logged.iter().try_fold(prefix.len(), |total, change| {
        total.checked_add(change.encoded_len()?.checked_add(4)?)
    })?;
    let mut body = Vec::with_capacity(size);
    body.extend_from_slice(prefix);
    for change in logged {
        let len = change.encoded_len()?;
        body.extend_from_slice(&u32::try_from(len).ok()?.to_be_bytes());
        change.write(&mut body)?;
    }
    Some(body)
}

/// Visits every length-prefixed record in a proposal without allocating.
pub(crate) fn for_each_record(mut body: &[u8], mut visit: impl FnMut(&[u8]) -> bool) -> bool {
    while let Some((length, rest)) = body.split_first_chunk::<4>() {
        let Some((record, next)) = usize::try_from(u32::from_be_bytes(*length))
            .ok()
            .and_then(|len| rest.split_at_checked(len))
        else {
            return false;
        };
        if !visit(record) {
            return false;
        }
        body = next;
    }
    body.is_empty()
}

/// A proposal's records.
#[cfg(test)]
pub(crate) fn records(body: &[u8]) -> Option<Vec<Vec<u8>>> {
    let mut out = Vec::new();
    for_each_record(body, |record| {
        out.push(record.to_vec());
        true
    })
    .then_some(out)
}
