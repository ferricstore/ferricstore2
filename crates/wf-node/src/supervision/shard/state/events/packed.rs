//! Packed LEB128 event stream codec and storage for spilled or cold-loaded
//! histories (ADR-014 step 4).
//!
//! Event layout: kind code, then `at`, version, fence and attempts as
//! LEB128; state as length and bytes; a lease flag with owner and deadline;
//! next run time plus one (0 for none); priority; the payload, result and
//! error reference versions (0 for none); a retry flag with the audit.

use wf_application::commands::flow::history::HistoryEvent;
use wf_domain::history::RetryHistory;
use wf_domain::policy::{Backoff, BackoffKind, RetryPolicy};
use wf_domain::retry::RetryDecision;
use wf_types::version::TimestampMillis;

use super::{kind_code, kind_of};

const BACKOFFS: [BackoffKind; 4] = [
    BackoffKind::None,
    BackoffKind::Fixed,
    BackoffKind::Linear,
    BackoffKind::Exponential,
];

/// Packed LEB128 event stream, oldest first.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct EncodedHistory {
    pub(super) bytes: Vec<u8>,
    pub(super) count: u32,
    pub(super) last_start: u32,
}

fn varint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let [low, ..] = value.to_le_bytes();
        let byte = low & 0x7F;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

fn bytes(out: &mut Vec<u8>, value: &[u8]) {
    varint(out, u64::try_from(value.len()).unwrap_or(u64::MAX));
    out.extend_from_slice(value);
}

/// The stream ended inside a value.
struct Truncated;

struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn u8(&mut self) -> Option<u8> {
        let (&byte, rest) = self.0.split_first()?;
        self.0 = rest;
        Some(byte)
    }

    fn varint(&mut self) -> Option<u64> {
        let mut value = 0_u64;
        for shift in (0..64).step_by(7) {
            let byte = self.u8()?;
            value |= u64::from(byte & 0x7F).checked_shl(shift)?;
            if byte & 0x80 == 0 {
                return Some(value);
            }
        }
        None
    }

    fn bytes(&mut self) -> Option<&'a [u8]> {
        let length = usize::try_from(self.varint()?).ok()?;
        let (head, rest) = self.0.split_at_checked(length)?;
        self.0 = rest;
        Some(head)
    }

    fn skip_bytes(&mut self) -> Option<()> {
        let length = usize::try_from(self.varint()?).ok()?;
        let (_, rest) = self.0.split_at_checked(length)?;
        self.0 = rest;
        Some(())
    }

    /// A value stored plus one, with 0 for none.
    fn optional(&mut self) -> Result<Option<u64>, Truncated> {
        self.varint()
            .map(|value| value.checked_sub(1))
            .ok_or(Truncated)
    }
}

fn encode_with_at(out: &mut Vec<u8>, event: &HistoryEvent, at: u64) -> Option<()> {
    out.push(kind_code(event.kind));
    for number in [at, event.version, event.fence, event.attempts] {
        varint(out, number);
    }
    bytes(out, &event.state);
    match &event.lease {
        None => out.push(0),
        Some((owner, deadline)) => {
            out.push(1);
            bytes(out, owner);
            varint(out, *deadline);
        }
    }
    varint(out, event.next_run_at.map_or(0, |at| at.saturating_add(1)));
    out.push(event.priority);
    for version in event.refs {
        varint(out, version.unwrap_or(0));
    }
    match &event.retry {
        None => out.push(0),
        Some(retry) => {
            out.push(1);
            encode_retry(out, retry)?;
        }
    }
    // A bit per present extra (value references, attributes, state
    // metadata), then each one's JSON.
    let mut present = 0_u8;
    for (bit, extra) in event.extras.iter().enumerate() {
        if extra.is_some() {
            present |= 1_u8.checked_shl(u32::try_from(bit).ok()?)?;
        }
    }
    out.push(present);
    for extra in event.extras.iter().flatten() {
        bytes(out, extra);
    }
    Some(())
}

fn encode_retry(out: &mut Vec<u8>, retry: &RetryHistory) -> Option<()> {
    out.push(match retry.decision {
        RetryDecision::Scheduled => 0,
        RetryDecision::Exhausted => 1,
    });
    bytes(out, &retry.run_state);
    varint(
        out,
        retry.next_run_at.map_or(0, |at| at.get().saturating_add(1)),
    );
    let policy = &retry.policy;
    varint(out, u64::from(policy.max_retries));
    out.push(
        u8::try_from(
            BACKOFFS
                .iter()
                .position(|kind| *kind == policy.backoff.kind)?,
        )
        .ok()?,
    );
    varint(out, policy.backoff.base_ms);
    varint(out, policy.backoff.max_ms);
    out.push(policy.backoff.jitter_pct);
    bytes(out, &policy.exhausted_to);
    Some(())
}

fn decode_retry(cursor: &mut Cursor<'_>) -> Option<RetryHistory> {
    let decision = match cursor.u8()? {
        0 => RetryDecision::Scheduled,
        1 => RetryDecision::Exhausted,
        _ => return None,
    };
    let run_state = cursor.bytes()?.to_vec();
    let next_run_at = cursor.optional().ok()?.map(TimestampMillis::new);
    let max_retries = u16::try_from(cursor.varint()?).ok()?;
    let kind = *BACKOFFS.get(usize::from(cursor.u8()?))?;
    let base_ms = cursor.varint()?;
    let max_ms = cursor.varint()?;
    let jitter_pct = cursor.u8()?;
    let exhausted_to = cursor.bytes()?.to_vec();
    Some(RetryHistory {
        decision,
        run_state,
        next_run_at,
        policy: RetryPolicy {
            max_retries,
            backoff: Backoff {
                kind,
                base_ms,
                max_ms,
                jitter_pct,
            },
            exhausted_to,
        },
    })
}

fn decode(cursor: &mut Cursor<'_>) -> Option<HistoryEvent> {
    let kind = kind_of(cursor.u8()?)?;
    let at = cursor.varint()?;
    let version = cursor.varint()?;
    let fence = cursor.varint()?;
    let attempts = cursor.varint()?;
    let state = cursor.bytes()?.to_vec();
    let lease = match cursor.u8()? {
        0 => None,
        1 => Some((cursor.bytes()?.to_vec(), cursor.varint()?)),
        _ => return None,
    };
    let next_run_at = cursor.optional().ok()?;
    let priority = cursor.u8()?;
    let refs = [
        cursor.optional().ok()?,
        cursor.optional().ok()?,
        cursor.optional().ok()?,
    ];
    let refs = refs.map(|version| version.map(|value| value.saturating_add(1)));
    let retry = match cursor.u8()? {
        0 => None,
        1 => Some(decode_retry(cursor)?),
        _ => return None,
    };
    let present = cursor.u8()?;
    let mut extras: [Option<Vec<u8>>; 7] = Default::default();
    for (bit, extra) in extras.iter_mut().enumerate() {
        if present & 1_u8.checked_shl(u32::try_from(bit).ok()?)? != 0 {
            *extra = Some(cursor.bytes()?.to_vec());
        }
    }
    Some(HistoryEvent {
        kind,
        at,
        version,
        state,
        fence,
        attempts,
        lease,
        next_run_at,
        priority,
        refs,
        retry,
        extras,
    })
}

fn skip_retry(cursor: &mut Cursor<'_>) -> Option<()> {
    match cursor.u8()? {
        0 | 1 => {}
        _ => return None,
    }
    cursor.skip_bytes()?;
    let _next_run_at = cursor.varint()?;
    let _max_retries = u16::try_from(cursor.varint()?).ok()?;
    let _kind = BACKOFFS.get(usize::from(cursor.u8()?))?;
    let _base_ms = cursor.varint()?;
    let _max_ms = cursor.varint()?;
    let _jitter = cursor.u8()?;
    cursor.skip_bytes()
}

/// Advances `cursor` across one encoded event without allocating any buffers,
/// matching [`decode`] validation byte-for-byte.
fn skip_one(cursor: &mut Cursor<'_>) -> Option<()> {
    let _kind = kind_of(cursor.u8()?)?;
    for _ in 0..4 {
        let _num = cursor.varint()?;
    }
    cursor.skip_bytes()?;
    match cursor.u8()? {
        0 => {}
        1 => {
            cursor.skip_bytes()?;
            let _deadline = cursor.varint()?;
        }
        _ => return None,
    }
    let _next_run_at = cursor.varint()?;
    let _priority = cursor.u8()?;
    for _ in 0..3 {
        let _ref_ver = cursor.varint()?;
    }
    match cursor.u8()? {
        0 => {}
        1 => skip_retry(cursor)?,
        _ => return None,
    }
    let present = cursor.u8()?;
    for bit in 0_u32..7 {
        if present & 1_u8.checked_shl(bit)? != 0 {
            cursor.skip_bytes()?;
        }
    }
    Some(())
}

impl EncodedHistory {
    pub(super) fn push(&mut self, event: &HistoryEvent, cap: u64) {
        let start = self.bytes.len();
        // Event ids rise, as Elixir's stream ids do: an event stamped before
        // the last one (a claim whose time is behind the Flow's) takes the
        // last one's time (audit gap G23).
        let at = event.at.max(self.last_at());
        // Appending directly into `self.bytes` uses `Vec`'s geometric growth
        // (amortized O(1), avoiding O(E^2) `reserve_exact` copies) without
        // prematurely doubling `INITIAL_HISTORY_CAP` on short spilled Flows.
        if encode_with_at(&mut self.bytes, event, at).is_none() {
            self.bytes.truncate(start);
            return;
        }
        self.last_start = u32::try_from(start).unwrap_or(u32::MAX);
        self.count = self.count.saturating_add(1);
        while u64::from(self.count) > cap.max(1) && self.drop_first() {}
    }

    pub(super) fn drop_first(&mut self) -> bool {
        let mut cursor = Cursor(&self.bytes);
        if skip_one(&mut cursor).is_none() {
            return false;
        }
        let length = self.bytes.len().saturating_sub(cursor.0.len());
        self.bytes.drain(..length);
        self.count = self.count.saturating_sub(1);
        self.last_start = self
            .last_start
            .saturating_sub(u32::try_from(length).unwrap_or(u32::MAX));
        true
    }

    /// The time of the newest event, or 0 with none: the field after its
    /// kind byte.
    pub(super) fn last_at(&self) -> u64 {
        let start = usize::try_from(self.last_start).unwrap_or(usize::MAX);
        match self.bytes.get(start..) {
            Some(last) if self.count > 0 => {
                let mut cursor = Cursor(last);
                cursor.u8().and_then(|_| cursor.varint()).unwrap_or(0)
            }
            _ => 0,
        }
    }

    pub(super) fn events(&self) -> Vec<HistoryEvent> {
        let mut cursor = Cursor(&self.bytes);
        let mut events = Vec::with_capacity(usize::try_from(self.count).unwrap_or(0));
        while !cursor.0.is_empty() {
            match decode(&mut cursor) {
                Some(event) => events.push(event),
                None => break,
            }
        }
        events
    }

    /// Decodes only the newest `count` events, skipping earlier events without
    /// heap allocation.
    pub(super) fn last_n(&self, count: usize) -> Vec<HistoryEvent> {
        let total = usize::try_from(self.count).unwrap_or(0);
        if count == 0 || total == 0 {
            return Vec::new();
        }
        if count == 1 {
            return self.last().into_iter().collect();
        }
        let mut cursor = Cursor(&self.bytes);
        let skip = total.saturating_sub(count);
        for _ in 0..skip {
            if skip_one(&mut cursor).is_none() {
                return Vec::new();
            }
        }
        let mut events = Vec::with_capacity(count.min(total));
        while !cursor.0.is_empty() {
            match decode(&mut cursor) {
                Some(event) => events.push(event),
                None => break,
            }
        }
        events
    }

    pub(super) fn last(&self) -> Option<HistoryEvent> {
        let start = usize::try_from(self.last_start).ok()?;
        decode(&mut Cursor(self.bytes.get(start..)?))
    }
}
