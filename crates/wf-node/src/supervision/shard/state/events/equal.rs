//! Two histories are equal when they hold the same events, inline or packed.

use super::inline::materialize_inline;
use super::{History, Repr};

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
