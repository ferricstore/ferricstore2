//! Claim token formatting and queue selection helpers for [`super`].

use std::borrow::Cow;

use wf_application::commands::queue::{ClaimFlows, Partition};

use super::super::Key;
use super::{Candidate, Due, Mode};

/// Entries scanned for a partition match before the earliest due time of
/// the whole queue is reported instead.
const DUE_SCAN: usize = 64;

/// The highest priority among `found` (sorted highest first) and how many
/// share it.
pub(super) fn top_of(found: &[Candidate]) -> Option<(u8, usize)> {
    let best = found.first()?.3;
    Some((
        best,
        found
            .iter()
            .take_while(|candidate| candidate.3 == best)
            .count(),
    ))
}

/// Index entries a request may take, in the order it takes them.
pub(super) fn modes(request: &ClaimFlows) -> &'static [Mode] {
    if request.running_only() {
        &[Mode::Expired]
    } else if request.reclaim.is_some() {
        &[Mode::Due, Mode::Expired]
    } else {
        &[Mode::Due]
    }
}

/// Writes `value` in decimal ASCII into `out` without `core::fmt`.
fn push_decimal(out: &mut Vec<u8>, mut value: u64) {
    let mut digits = [b'0'; 20];
    let mut used = 0_usize;
    for slot in digits.iter_mut().rev() {
        *slot = b'0'.wrapping_add(u8::try_from(value % 10).unwrap_or(0));
        value /= 10;
        used = used.saturating_add(1);
        if value == 0 {
            break;
        }
    }
    let start = digits.len().saturating_sub(used);
    out.extend_from_slice(digits.get(start..).unwrap_or_default());
}

/// Formats `<worker>:<now>:<lease_fence>` into a reusable byte buffer.
pub(super) fn write_claim_token(out: &mut Vec<u8>, worker: &[u8], now: u64, lease_fence: u64) {
    out.clear();
    out.reserve(worker.len().saturating_add(24));
    out.extend_from_slice(worker);
    out.push(b':');
    push_decimal(out, now);
    out.push(b':');
    push_decimal(out, lease_fence);
}

/// Formats `<worker>:<now>:<lease_fence>` directly into a byte buffer.
pub(super) fn claim_token(worker: &[u8], now: u64, lease_fence: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(worker.len().saturating_add(24));
    write_claim_token(&mut out, worker, now, lease_fence);
    out
}

/// Normalizes worker bytes identically to `String::from_utf8_lossy` once per
/// claim pass instead of once per claimed Flow.
pub(super) fn worker_text(worker: &[u8]) -> Cow<'_, [u8]> {
    match String::from_utf8_lossy(worker) {
        Cow::Borrowed(text) => Cow::Borrowed(text.as_bytes()),
        Cow::Owned(text) => Cow::Owned(text.into_bytes()),
    }
}

/// The earliest due time after `now` in one queue, preferring an entry in
/// an allowed partition among the first [`DUE_SCAN`].
pub(super) fn next_due(
    due: &Due,
    now: u64,
    request: &ClaimFlows,
    partitions: Option<&[Partition]>,
) -> Option<u64> {
    let mut first: Option<u64> = None;
    for ((at, _), key) in due.range((now.saturating_add(1), 0)..).take(DUE_SCAN) {
        if first.is_none() {
            first = Some(*at);
        }
        if request.allows(partitions, &key.0) {
            return Some(*at);
        }
    }
    first
}

/// Reclaimed before due Flows: `ceil(limit * ratio / 100)`, at least one.
pub(super) fn first_reclaim(limit: usize, ratio: u8) -> usize {
    limit
        .saturating_mul(usize::from(ratio.min(100)))
        .saturating_add(99)
        .checked_div(100)
        .unwrap_or(0)
        .max(1)
        .min(limit)
}

/// Whether `name` is in `request.states` (or `request.states` is empty).
pub(super) fn allows_state(request: &ClaimFlows, name: &[u8]) -> bool {
    request.states.is_empty()
        || request
            .states
            .iter()
            .any(|wanted| wanted.as_slice() == name)
}

/// Collects eligible keys from one already-sorted due map.
pub(super) fn take_due<'a>(
    due: &'a Due,
    now: u64,
    request: &'a ClaimFlows,
    partitions: Option<&'a [Partition]>,
    limit: usize,
) -> impl Iterator<Item = ((u64, u64), &'a Key)> {
    due.range(..=(now, u64::MAX))
        .filter(move |(_, key)| request.allows(partitions, &key.0))
        .take(limit)
        .map(|(slot, key)| (*slot, key))
}
