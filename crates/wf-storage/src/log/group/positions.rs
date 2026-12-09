//! Where batches went (ADR-024): for a log whose owner asks
//! ([`super::GroupLog::track_positions`]), the writer keeps, for each batch
//! it wrote, the block its first record went to and the record's index in
//! it, until the owner takes it.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};

use super::Position;
use super::block::Placed;

/// The positions of written batches not taken yet, in strictly increasing
/// sequence order.
#[derive(Default)]
pub(super) struct Positions {
    tracking: AtomicBool,
    placed: Mutex<VecDeque<(u64, Position)>>,
}

impl Positions {
    pub(super) fn track(&self) {
        self.tracking.store(true, Ordering::Release);
    }

    /// Keeps where the batches `sequences` went: `placed` in a write that
    /// started at byte `base` of `segment`.
    pub(super) fn record(&self, sequences: &[u64], placed: &[Placed], (segment, base): (u64, u64)) {
        if !self.tracking.load(Ordering::Acquire) {
            return;
        }
        let mut kept = self.placed.lock().unwrap_or_else(PoisonError::into_inner);
        kept.reserve(sequences.len());
        for (sequence, (offset, index)) in sequences.iter().zip(placed) {
            let offset = u64::try_from(*offset)
                .ok()
                .and_then(|offset| base.checked_add(offset));
            if let Some(offset) = offset {
                kept.push_back((
                    *sequence,
                    Position {
                        segment,
                        offset,
                        index: *index,
                    },
                ));
            }
        }
    }

    /// Where batch `sequence` went, taken.
    pub(super) fn take(&self, sequence: u64) -> Option<Position> {
        let mut kept = self.placed.lock().unwrap_or_else(PoisonError::into_inner);
        if kept.front().is_some_and(|(first, _)| *first == sequence) {
            return kept.pop_front().map(|(_, position)| position);
        }
        let found = kept
            .binary_search_by_key(&sequence, |(stored, _)| *stored)
            .ok()?;
        kept.remove(found).map(|(_, position)| position)
    }

    /// Drops the positions of the batches before `sequence`, which their
    /// owner will not ask for.
    pub(super) fn forget_before(&self, sequence: u64) {
        let mut kept = self.placed.lock().unwrap_or_else(PoisonError::into_inner);
        while kept.front().is_some_and(|(stored, _)| *stored < sequence) {
            kept.pop_front();
        }
    }
}
