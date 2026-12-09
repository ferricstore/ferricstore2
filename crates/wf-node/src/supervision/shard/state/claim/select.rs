//! Claim token formatting, queue matching, and O(1) candidate selection
//! helpers for [`super`].

use std::borrow::Cow;
use std::cmp::Reverse;
use std::sync::Arc;

use wf_application::commands::queue::{ClaimFlows, Partition};

use super::super::cold::names::{STATE_RUNNING, builtin_state_bytes};
use super::super::records::{SlotId, Table};
use super::super::{Key, QueueKey, ShardState};
use super::{Candidate, Due, Mode};

/// Entries scanned for a partition match before the earliest due time of
/// the whole queue is reported instead.
const DUE_SCAN: usize = 64;

/// The highest priority among `found` (sorted highest first) and how many
/// share it.
pub(super) fn top_of(found: &[Candidate]) -> Option<(u8, usize)> {
    let best = found.first()?.priority;
    Some((
        best,
        found
            .iter()
            .take_while(|candidate| candidate.priority == best)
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
    records: &Table,
    now: u64,
    request: &ClaimFlows,
    partitions: Option<&[Partition]>,
) -> Option<u64> {
    let unfiltered = partitions.is_none() && request.any_partition;
    let mut first: Option<u64> = None;
    for ((at, _), &slot_id) in due.range((now.saturating_add(1), 0)..).take(DUE_SCAN) {
        if unfiltered {
            return Some(*at);
        }
        if first.is_none() {
            first = Some(*at);
        }
        if records
            .slot_kv(slot_id)
            .is_some_and(|(key, _)| request.allows(partitions, &key.0))
        {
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

/// Collects eligible `(slot_key, slot_id)` pairs from one already-sorted due
/// map using O(1) slab lookups only when partition filtering is active.
pub(super) fn take_due<'a>(
    due: &'a Due,
    records: &'a Table,
    now: u64,
    request: &'a ClaimFlows,
    partitions: Option<&'a [Partition]>,
    limit: usize,
) -> impl Iterator<Item = ((u64, u64), SlotId)> + 'a {
    let unfiltered = partitions.is_none() && request.any_partition;
    due.range(..=(now, u64::MAX))
        .filter(move |&(_, &slot_id)| {
            unfiltered
                || records
                    .slot_kv(slot_id)
                    .is_some_and(|(key, _)| request.allows(partitions, &key.0))
        })
        .take(limit)
        .map(|(slot, &slot_id)| (*slot, slot_id))
}

impl ShardState {
    fn state_matches(&self, request: &ClaimFlows, mode: Mode, state_id: u32) -> bool {
        let running = state_id == STATE_RUNNING;
        match mode {
            Mode::Expired => running,
            Mode::Due => {
                !running
                    && (request.states.is_empty()
                        || self
                            .names
                            .name(state_id)
                            .is_some_and(|name| allows_state(request, name)))
            }
        }
    }

    /// Queues of `mode` whose type, state and priority match the request.
    pub(super) fn matching<'a>(
        &'a self,
        request: &'a ClaimFlows,
        mode: Mode,
    ) -> impl Iterator<Item = (QueueKey, &'a Due)> {
        let type_id = self.names.lookup(&request.flow_type);
        self.queues.iter().filter_map(move |(&queue, due)| {
            let matched = type_id == Some(queue.type_id)
                && !due.is_empty()
                && self.state_matches(request, mode, queue.state_id)
                && request
                    .priority
                    .is_none_or(|priority| priority == queue.priority);
            matched.then_some((queue, due))
        })
    }

    /// Resolves `state_id` to its name bytes without per-Flow `Arc` cloning:
    /// built-in states use static slices; custom states reuse `cached`.
    pub(super) fn resolve_state_bytes<'a>(
        &self,
        state_id: u32,
        cached: &'a mut Option<(u32, Arc<[u8]>)>,
    ) -> Option<&'a [u8]> {
        if let Some(builtin) = builtin_state_bytes(state_id) {
            return Some(builtin);
        }
        if cached.as_ref().is_none_or(|(id, _)| *id != state_id) {
            let name = Arc::clone(self.names.name(state_id)?);
            *cached = Some((state_id, name));
        }
        cached.as_ref().map(|(_, name)| name.as_ref())
    }

    /// Whether the hot entry at `slot` is past its active-time limit at `now`.
    pub(super) fn overdue_slot(&self, slot: SlotId, now: u64) -> Option<Key> {
        let (key, entry) = self.records.slot_kv(slot)?;
        Self::deadline_slot(entry)
            .is_some_and(|(deadline, _)| deadline <= now)
            .then(|| key.clone())
    }

    #[inline]
    fn candidate_of(&self, slot: SlotId, priority: u8) -> Option<Candidate> {
        let entry = self.records.slot(slot)?;
        Some(Candidate {
            slot,
            state_id: entry.state_id,
            fence: entry.record.fence().get(),
            priority,
        })
    }

    fn candidates_single_queue(
        &self,
        due: &Due,
        priority: u8,
        (now, limit): (u64, usize),
        (request, partitions): (&ClaimFlows, Option<&[Partition]>),
        out: &mut Vec<Candidate>,
    ) {
        let unfiltered = partitions.is_none() && request.any_partition;
        out.reserve(limit.min(due.len()));
        for (_, &slot_id) in due.range(..=(now, u64::MAX)) {
            let Some((key, entry)) = self.records.slot_kv(slot_id) else {
                continue;
            };
            if !unfiltered && !request.allows(partitions, &key.0) {
                continue;
            }
            out.push(Candidate {
                slot: slot_id,
                state_id: entry.state_id,
                fence: entry.record.fence().get(),
                priority,
            });
            if out.len() >= limit {
                break;
            }
        }
    }

    /// Populates `out` with index entries of `mode` matching the request whose
    /// time has come: higher priority first, then due time or lease deadline,
    /// then creation order. Uses O(1) slab indexing with zero hash probes.
    pub(super) fn candidates_into(
        &self,
        now: u64,
        request: &ClaimFlows,
        mode: Mode,
        limit: usize,
        partitions: Option<&[Partition]>,
        out: &mut Vec<Candidate>,
    ) {
        out.clear();
        let mut matched = self.matching(request, mode);
        let Some((first_queue, first_due)) = matched.next() else {
            return;
        };
        let second = matched.next();
        // Common fast path: one non-FIFO queue is already sorted by (due, seq).
        if second.is_none() && (mode != Mode::Due || self.policies.is_empty()) {
            self.candidates_single_queue(
                first_due,
                first_queue.priority,
                (now, limit),
                (request, partitions),
                out,
            );
            return;
        }
        let mut found: Vec<(Reverse<u8>, (u64, u64), SlotId)> = Vec::new();
        for (queue, due) in std::iter::once((first_queue, first_due))
            .chain(second)
            .chain(matched)
        {
            if mode == Mode::Due
                && let Some(heads) = self.lane_heads(queue, now, request, partitions)
            {
                found.extend(
                    heads
                        .into_iter()
                        .map(|(slot, slot_id)| (Reverse(queue.priority), slot, slot_id)),
                );
                continue;
            }
            let eligible = take_due(due, &self.records, now, request, partitions, limit)
                .map(|(slot, slot_id)| (Reverse(queue.priority), slot, slot_id));
            found.extend(eligible);
        }
        found.sort_unstable_by_key(|(priority, slot, _)| (*priority, *slot));
        found.truncate(limit);
        out.reserve(found.len());
        for (Reverse(priority), _, slot_id) in found {
            if let Some(candidate) = self.candidate_of(slot_id, priority) {
                out.push(candidate);
            }
        }
    }
}
