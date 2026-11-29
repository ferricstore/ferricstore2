//! Where batches went (ADR-024): for a log whose owner asks
//! ([`super::GroupLog::track_positions`]), the writer keeps, for each batch
//! it wrote, the block its first record went to and the record's index in
//! it, until the owner takes it.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};

use super::Position;
use super::block::Placed;

/// The positions of written batches not taken yet.
#[derive(Default)]
pub(super) struct Positions {
    tracking: AtomicBool,
    placed: Mutex<BTreeMap<u64, Position>>,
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
        for (sequence, (offset, index)) in sequences.iter().zip(placed) {
            let offset = u64::try_from(*offset)
                .ok()
                .and_then(|offset| base.checked_add(offset));
            if let Some(offset) = offset {
                kept.insert(
                    *sequence,
                    Position {
                        segment,
                        offset,
                        index: *index,
                    },
                );
            }
        }
    }

    /// Where batch `sequence` went, taken.
    pub(super) fn take(&self, sequence: u64) -> Option<Position> {
        self.placed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&sequence)
    }

    /// Drops the positions of the batches before `sequence`, which their
    /// owner will not ask for.
    pub(super) fn forget_before(&self, sequence: u64) {
        let mut kept = self.placed.lock().unwrap_or_else(PoisonError::into_inner);
        *kept = kept.split_off(&sequence);
    }
}
