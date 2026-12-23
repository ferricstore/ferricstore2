//! A Flow's history kept inline for short lifecycles and packed as a compact
//! LEB128 byte stream when spilled or loaded from disk (ADR-014 step 4).
//!
//! Short Create -> Claim -> Complete lifecycles live inline inside [`History`]
//! (88 bytes, zero heap allocation, zero varint encoding while hot) and encode
//! directly into cold batches on demotion. Any longer or richer history spills
//! seamlessly into [`EncodedHistory`].

mod direct;
mod inline;
mod packed;
mod snapshot;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use wf_application::commands::flow::history::{HistoryEvent, HistoryKind};

use super::super::image::{KINDS, event_kind_code};
use super::tally::Recording;
use direct::INITIAL_HISTORY_CAP;
use inline::{FastEvent, INLINE_EVENTS, INLINE_STATE_BUF, encode_fast_event, materialize_inline};
use packed::EncodedHistory;

#[derive(Clone, Debug)]
enum Repr {
    Inline {
        base_at: u64,
        events: [FastEvent; INLINE_EVENTS],
        worker: Option<Arc<[u8]>>,
        len: u8,
        state_buf_len: u8,
        priority: u8,
        state_buf: [u8; INLINE_STATE_BUF],
    },
    Encoded(EncodedHistory),
}

/// Flow history events, oldest first: kept inline for short fast-path
/// lifecycles and spilled to packed LEB128 bytes otherwise.
#[derive(Clone, Debug)]
pub(crate) struct History(Repr);

impl Default for History {
    fn default() -> Self {
        Self(Repr::Inline {
            base_at: 0,
            events: [FastEvent::EMPTY; INLINE_EVENTS],
            worker: None,
            len: 0,
            state_buf_len: 0,
            priority: 0,
            state_buf: [0_u8; INLINE_STATE_BUF],
        })
    }
}

impl PartialEq for History {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (
                Repr::Inline {
                    base_at: left_base,
                    events: left_events,
                    worker: left_worker,
                    len: left_len,
                    state_buf_len: left_state_len,
                    priority: left_priority,
                    state_buf: left_state_buf,
                },
                Repr::Inline {
                    base_at: right_base,
                    events: right_events,
                    worker: right_worker,
                    len: right_len,
                    state_buf_len: right_state_len,
                    priority: right_priority,
                    state_buf: right_state_buf,
                },
            ) => {
                if left_len != right_len {
                    return false;
                }
                if *left_len == 0 {
                    return true;
                }
                let n = usize::from(*left_len);
                let sn = usize::from(*left_state_len);
                left_base == right_base
                    && left_priority == right_priority
                    && left_worker == right_worker
                    && left_state_len == right_state_len
                    && left_events.get(..n) == right_events.get(..n)
                    && left_state_buf.get(..sn) == right_state_buf.get(..sn)
            }
            (Repr::Encoded(left), Repr::Encoded(right)) => left == right,
            (
                Repr::Inline {
                    base_at,
                    events,
                    worker,
                    len,
                    priority,
                    state_buf,
                    ..
                },
                Repr::Encoded(encoded),
            )
            | (
                Repr::Encoded(encoded),
                Repr::Inline {
                    base_at,
                    events,
                    worker,
                    len,
                    priority,
                    state_buf,
                    ..
                },
            ) => {
                if u32::from(*len) != encoded.count {
                    return false;
                }
                if *len == 0 {
                    return encoded.bytes.is_empty() && encoded.last_start == 0;
                }
                materialize_inline(
                    *base_at,
                    events,
                    *len,
                    *priority,
                    state_buf,
                    worker.as_deref(),
                    encoded.bytes.len(),
                ) == *encoded
            }
        }
    }
}

impl Eq for History {}

/// The domain event kinds by their index, then 14 for `value_put`.
pub(crate) const fn kind_code(kind: HistoryKind) -> u8 {
    match kind {
        HistoryKind::Event(kind) => event_kind_code(kind),
        HistoryKind::ValuePut => 14,
        HistoryKind::Signaled => 15,
        HistoryKind::Rewound => 16,
        HistoryKind::Released => 17,
    }
}

pub(crate) fn kind_of(code: u8) -> Option<HistoryKind> {
    match code {
        14 => Some(HistoryKind::ValuePut),
        15 => Some(HistoryKind::Signaled),
        16 => Some(HistoryKind::Rewound),
        17 => Some(HistoryKind::Released),
        code => KINDS
            .get(usize::from(code))
            .copied()
            .map(HistoryKind::Event),
    }
}

impl History {
    #[cfg(test)]
    fn is_inline(&self) -> bool {
        matches!(self.0, Repr::Inline { .. })
    }

    /// Materializes `self` into [`EncodedHistory`] if inline, then runs `f`.
    fn with_encoded<R>(&mut self, f: impl FnOnce(&mut EncodedHistory) -> R) -> R {
        match &mut self.0 {
            Repr::Encoded(encoded) => f(encoded),
            Repr::Inline {
                base_at,
                events,
                worker,
                len,
                priority,
                state_buf,
                ..
            } => {
                let cap = if *len > 0 { INITIAL_HISTORY_CAP } else { 0 };
                let mut encoded = materialize_inline(
                    *base_at,
                    events,
                    *len,
                    *priority,
                    state_buf,
                    worker.as_deref(),
                    cap,
                );
                let result = f(&mut encoded);
                self.0 = Repr::Encoded(encoded);
                result
            }
        }
    }

    /// Appends an event, then drops the oldest beyond `cap`.
    fn append(&mut self, event: &HistoryEvent, cap: u64) {
        self.with_encoded(|encoded| encoded.push(event, cap));
    }

    /// Records an event, dropping the oldest beyond what is kept.
    pub(super) fn push(&mut self, event: &HistoryEvent, mut recording: Recording<'_>) {
        recording.count(event.kind);
        self.append(event, recording.cap);
    }

    /// Appends `event` after clamping `event.at` to the monotonic floor so the
    /// caller retains the exact stored timestamp for WAL logging without
    /// re-decoding from the stream.
    pub(super) fn push_clamped(&mut self, event: &mut HistoryEvent, recording: Recording<'_>) {
        event.at = event.at.max(self.last_at());
        self.push(event, recording);
    }

    /// Timestamp of the newest stored event, or 0 when empty.
    pub(crate) fn last_at(&self) -> u64 {
        match &self.0 {
            Repr::Inline {
                base_at,
                events,
                len,
                ..
            } => usize::from(*len)
                .checked_sub(1)
                .and_then(|idx| events.get(idx))
                .map_or(0, |event| event.at(*base_at)),
            Repr::Encoded(encoded) => encoded.last_at(),
        }
    }

    /// How many events are kept.
    pub(crate) fn len(&self) -> u32 {
        match &self.0 {
            Repr::Inline { len, .. } => u32::from(*len),
            Repr::Encoded(encoded) => encoded.count,
        }
    }

    /// Every event, oldest first; stops at the first undecodable one.
    pub(crate) fn events(&self) -> Vec<HistoryEvent> {
        match &self.0 {
            Repr::Inline {
                base_at,
                events,
                worker,
                len,
                priority,
                state_buf,
                ..
            } => events
                .iter()
                .take(usize::from(*len))
                .map(|event| {
                    event.to_history_event(*base_at, *priority, state_buf, worker.as_deref())
                })
                .collect(),
            Repr::Encoded(encoded) => encoded.events(),
        }
    }

    /// The newest `count` events, oldest first.
    pub(crate) fn last_n(&self, count: usize) -> Vec<HistoryEvent> {
        match &self.0 {
            Repr::Inline {
                base_at,
                events,
                worker,
                len,
                priority,
                state_buf,
                ..
            } => {
                let total = usize::from(*len);
                let skip = total.saturating_sub(count);
                events
                    .iter()
                    .take(total)
                    .skip(skip)
                    .map(|event| {
                        event.to_history_event(*base_at, *priority, state_buf, worker.as_deref())
                    })
                    .collect()
            }
            Repr::Encoded(encoded) => encoded.last_n(count),
        }
    }

    /// The newest event.
    pub(crate) fn last(&self) -> Option<HistoryEvent> {
        match &self.0 {
            Repr::Inline {
                base_at,
                events,
                worker,
                len,
                priority,
                state_buf,
                ..
            } => usize::from(*len)
                .checked_sub(1)
                .and_then(|idx| events.get(idx))
                .map(|event| {
                    event.to_history_event(*base_at, *priority, state_buf, worker.as_deref())
                }),
            Repr::Encoded(encoded) => encoded.last(),
        }
    }

    /// Upper-bound byte estimate for [`Self::encode_packed_into`].
    pub(crate) fn packed_estimate(&self) -> usize {
        match &self.0 {
            Repr::Inline {
                len,
                state_buf_len,
                worker,
                ..
            } => 8_usize
                .saturating_add(usize::from(*len).saturating_mul(48))
                .saturating_add(usize::from(*state_buf_len))
                .saturating_add(worker.as_ref().map_or(0, |w| w.len().saturating_add(12))),
            Repr::Encoded(encoded) => 8_usize.saturating_add(encoded.bytes.len()),
        }
    }

    /// Appends the packed cold-file form (`count`, `last_start`, stream bytes)
    /// directly into `out` with zero intermediate heap allocation (ADR-016).
    pub(crate) fn encode_packed_into(&self, out: &mut Vec<u8>) {
        match &self.0 {
            Repr::Inline {
                base_at,
                events,
                worker,
                len,
                priority,
                state_buf,
                ..
            } => {
                let count = u32::from(*len);
                out.extend_from_slice(&count.to_be_bytes());
                let last_slot = out.len();
                out.extend_from_slice(&[0_u8; 4]);
                let stream_start = out.len();
                let mut last_start = 0_u32;
                for event in events.iter().take(usize::from(*len)) {
                    last_start =
                        u32::try_from(out.len().saturating_sub(stream_start)).unwrap_or(u32::MAX);
                    encode_fast_event(
                        out,
                        *base_at,
                        *priority,
                        state_buf,
                        worker.as_deref(),
                        event,
                    );
                }
                if let Some(slot) = out.get_mut(last_slot..stream_start) {
                    slot.copy_from_slice(&last_start.to_be_bytes());
                }
            }
            Repr::Encoded(encoded) => {
                out.extend_from_slice(&encoded.count.to_be_bytes());
                out.extend_from_slice(&encoded.last_start.to_be_bytes());
                out.extend_from_slice(&encoded.bytes);
            }
        }
    }

    /// A history from its packed form; `None` when the count or offset do
    /// not fit the bytes.
    pub(crate) fn from_packed(bytes: Vec<u8>, count: u32, last_start: u32) -> Option<Self> {
        let fits = usize::try_from(last_start)
            .is_ok_and(|start| start < bytes.len() || (bytes.is_empty() && start == 0));
        (fits && (count > 0) != bytes.is_empty()).then_some(Self(Repr::Encoded(EncodedHistory {
            bytes,
            count,
            last_start,
        })))
    }

    /// A history of these events, in order.
    pub(crate) fn of(events: &[HistoryEvent], cap: u64) -> Self {
        let mut history = Self::default();
        for event in events {
            history.append(event, cap);
        }
        history
    }
}
