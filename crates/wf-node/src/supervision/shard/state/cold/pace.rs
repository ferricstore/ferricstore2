//! When a shard being built moves what it need not hold to disk (ADR-054).
//! Replay and an install bring Flows far faster than a running node does:
//! holding the finished ones and the big values to the end, or for as long as
//! a running node keeps them, would take as much memory as they have bytes.

use std::time::Instant;

/// Bytes that arrive between two waits for the moves on their way, at most.
pub(crate) const SETTLE_EVERY: usize = 16 * 1024 * 1024;
/// Bytes that arrive between two moves, at most.
#[cfg(test)]
pub(crate) const COOL_EVERY: usize = SETTLE_EVERY >> 2;

/// How far the next move is.
pub(crate) struct Pace {
    /// Bytes that arrive between two waits; a move comes four times as often.
    settle_every: usize,
    /// Bytes since the last move, and since the last wait.
    since: (usize, usize),
    /// When the last move was.
    last: Instant,
}

/// A move that is due.
pub(crate) struct Due {
    /// Big values in memory by then go: those that came since may be part
    /// of a Flow about to finish, which takes them along.
    pub(crate) noted_by: Instant,
    /// Whether to wait for all on its way.
    pub(crate) wait: bool,
}

impl Pace {
    /// That of all the shards of an opening node together.
    pub(crate) fn new() -> Self {
        Self::within(SETTLE_EVERY)
    }

    /// That of one shard, which may have `sending` bytes of big values on
    /// their way to disk: every shard is filled at once, and each holds what
    /// arrived since its last wait.
    pub(crate) fn within(sending: usize) -> Self {
        Self {
            settle_every: sending.min(SETTLE_EVERY),
            since: (0, 0),
            last: Instant::now(),
        }
    }

    /// `bytes` more arrived: the move that is due, if one is.
    pub(crate) fn arrived(&mut self, bytes: usize) -> Option<Due> {
        let (cooled, settled) = &mut self.since;
        *cooled = cooled.saturating_add(bytes);
        *settled = settled.saturating_add(bytes);
        if *cooled < self.settle_every >> 2 {
            return None;
        }
        *cooled = 0;
        let wait = *settled >= self.settle_every;
        if wait {
            *settled = 0;
        }
        Some(Due {
            noted_by: std::mem::replace(&mut self.last, Instant::now()),
            wait,
        })
    }
}
