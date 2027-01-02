//! What a proposer was handed (ADR-041), which a snapshot of the machine, a
//! promotion and a leader that is to hand leadership on look at.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// How many lanes count their rounds apart; a lane past them shares a count.
const COUNTED_LANES: usize = 64;

/// One lane's count on its own cache line.
#[derive(Default)]
#[repr(align(128))]
struct Lane(AtomicU64);

/// The rounds with changes this start's proposer was handed (ADR-041).
pub(in super::super) struct Handed {
    lanes: [Lane; COUNTED_LANES],
    /// Whether one of them was lost: its node is stopped then (ADR-018).
    lost: AtomicBool,
}

impl Default for Handed {
    fn default() -> Self {
        Self {
            lanes: std::array::from_fn(|_| Lane::default()),
            lost: AtomicBool::new(false),
        }
    }
}

impl Handed {
    /// Counts a round with changes handed on on `lane`.
    pub(in super::super) fn add(&self, lane: u16) {
        if let Some(counted) = usize::from(lane)
            .checked_rem(COUNTED_LANES)
            .and_then(|index| self.lanes.get(index))
        {
            counted.0.fetch_add(1, Ordering::Release);
        }
    }

    /// The rounds counted on every lane.
    pub(in super::super) fn total(&self) -> u64 {
        self.lanes.iter().fold(0, |total, counted| {
            total.wrapping_add(counted.0.load(Ordering::Acquire))
        })
    }

    /// One of them will never be committed.
    pub(in super::super) fn lose(&self) {
        self.lost.store(true, Ordering::Release);
    }

    /// Whether one of them was lost.
    pub(in super::super) fn lost(&self) -> bool {
        self.lost.load(Ordering::Acquire)
    }
}
