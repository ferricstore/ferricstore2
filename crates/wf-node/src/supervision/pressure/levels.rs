//! At what level of a thing that fills up the node stops taking new Flows,
//! when it takes them again, and how soon it looks again (ADR-054).

use std::time::Duration;

use wf_storage::usage::Space;

use super::KeepFree;

#[cfg(test)]
mod tests;

pub(super) const MIB: u64 = 1024 * 1024;

/// The most a level may keep of a small machine, in percent.
const MOST_PERCENT: u64 = 30;
/// What is kept of memory, in percent: Elixir's node stops at 88%.
const MEMORY_PERCENT: u64 = 12;
/// What the requests under way may still take of it.
const LEAST_MEMORY: u64 = 160 * MIB;
/// How far memory falls below the level before new Flows come again, in
/// percent of the limit, as in Elixir's node.
const MEMORY_BACK_PERCENT: u64 = 4;
/// What is still kept where memory is full, in percent of what is where new
/// Flows stop (ADR-056).
const FULL_PERCENT: u64 = 50;
/// What the writes under way may still take there, and the most of what is
/// kept that it is on a small machine, in percent.
const LEAST_FULL: u64 = 128 * MIB;
const MOST_FULL_PERCENT: u64 = 67;
/// How far memory falls below that level before the node is no longer full, in
/// percent of the limit.
const FULL_BACK_PERCENT: u64 = 2;
/// What the log takes before the next snapshot lets it go.
const LOG_BYTES: u64 = 512 * MIB;
/// A snapshot is not worth taking for less.
const LEAST_FREED: u64 = 64 * MIB;

/// Bytes a second a node may take of memory or disk at most.
const FASTEST: u64 = 4 * 1024 * MIB;

/// Bytes a shard has on their way to disk at most.
const MOST_SENDING: usize = 64 * 1024 * 1024;
/// The part of the memory all shards' may take together.
const SENDING_PART: u64 = 16;

/// The bytes of finished Flows and values each of `shards` shards may have on
/// their way to disk in a process that may hold `limit` bytes; at least one, so
/// that something always goes.
pub(super) fn sending(limit: Option<u64>, shards: u16) -> usize {
    let part = limit.and_then(|limit| {
        let each = SENDING_PART.checked_mul(u64::from(shards.max(1)))?;
        usize::try_from(limit.checked_div(each)?).ok()
    });
    part.map_or(MOST_SENDING, |part| part.clamp(1, MOST_SENDING))
}

/// The part of the memory a file written in the background may have waiting
/// for the disk, and the least worth a sync.
const UNSYNCED_PART: u64 = 64;
const LEAST_UNSYNCED: u64 = 4 * MIB;

/// The bytes a file written in the background may have waiting for the disk
/// in a process that may hold `limit` bytes (ADR-056).
pub(super) fn unsynced(limit: Option<u64>) -> u64 {
    limit.map_or(u64::MAX, |limit| {
        limit.div_euclid(UNSYNCED_PART).max(LEAST_UNSYNCED)
    })
}

/// What stays free of a disk of `size` bytes past what the node must still
/// write: what its log takes until a snapshot lets it go.
fn spare(size: u64) -> u64 {
    LOG_BYTES.min(percent(size, MOST_PERCENT))
}

/// Whether more than that is free.
pub(crate) fn roomy(space: Space) -> bool {
    space.free > spare(space.size)
}

/// What a process that may hold `limit` bytes keeps of them when it takes no
/// new Flows.
fn kept(limit: u64) -> u64 {
    percent(limit, MEMORY_PERCENT)
        .max(LEAST_MEMORY)
        .min(percent(limit, MOST_PERCENT))
}

fn percent(of: u64, percent: u64) -> u64 {
    of.checked_div(100).unwrap_or(0).saturating_mul(percent)
}

/// What a node still writes to its disk without a new Flow, from what it
/// has there and in memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Owed {
    /// The bytes of its largest snapshot.
    pub(super) snapshot: u64,
    /// Those of its log.
    pub(super) log: u64,
    /// Those of the values on disk that Flows in memory have.
    pub(super) values: u64,
    /// Those of the cold files that go with the next snapshot.
    pub(super) unused: u64,
    /// The bytes the process holds, where the system tells.
    pub(super) held: Option<u64>,
    /// The memory a snapshot may take while it is gathered; what is past it
    /// waits on the disk.
    pub(super) room: u64,
}

impl Owed {
    /// The next snapshot: what the last one holds and the log did since, and
    /// no more than there is in memory.
    fn next(self) -> u64 {
        let since = self.snapshot.saturating_add(self.log);
        self.held.map_or(since, |held| held.min(since))
    }

    /// The bytes it writes. A Flow that finishes is written to its cold file
    /// and is not in the snapshot after, so that is the same bytes; a value
    /// on disk is in no snapshot, and is written once more.
    pub(super) fn bytes(self) -> u64 {
        let next = self.next();
        next.saturating_add(next.saturating_sub(self.room))
            .saturating_add(self.values)
    }

    /// Whether a snapshot now frees much more than it takes: the last one,
    /// the log and unused cold files hold Flows that finished since.
    pub(super) fn outdated(self) -> bool {
        let held = self.held.unwrap_or(0);
        let worth = held.saturating_add(held >> 2).max(LEAST_FREED);
        let goes = self.snapshot.saturating_add(self.log);
        goes.saturating_add(self.unused) >= worth
    }
}

/// The levels of one thing that fills up, in bytes used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Levels {
    /// From here on the node takes no new Flows.
    stop: u64,
    /// Below here it takes them again.
    resume: u64,
}

impl Levels {
    /// The levels of a process that may hold `limit` bytes.
    pub(super) fn memory(limit: u64) -> Self {
        Self::keeping(limit, kept(limit), MEMORY_BACK_PERCENT)
    }

    /// Those from which such a process takes nothing that only adds to Flows:
    /// what is between the two is for the Flows it has.
    pub(super) fn full(limit: u64) -> Self {
        let kept = kept(limit);
        let least = LEAST_FULL.min(percent(kept, MOST_FULL_PERCENT));
        let kept = percent(kept, FULL_PERCENT).max(least);
        Self::keeping(limit, kept, FULL_BACK_PERCENT)
    }

    /// Stops with `kept` bytes of `limit` left, and starts again `back` percent
    /// of the limit lower.
    fn keeping(limit: u64, kept: u64, back: u64) -> Self {
        let stop = limit.saturating_sub(kept);
        let resume = stop.saturating_sub(percent(limit, back));
        Self { stop, resume }
    }

    /// The levels of a disk of `size` bytes: as much stays free as `keep`
    /// says, or as the node needs to finish the Flows it has: the `owed`
    /// bytes and those of its log until a snapshot lets it go.
    pub(super) fn disk(keep: KeepFree, size: u64, owed: u64) -> Option<Self> {
        let (owed, spare) = match keep {
            KeepFree::Nothing => return None,
            KeepFree::Bytes(bytes) => (0, bytes),
            KeepFree::AsNeeded => (owed, spare(size)),
        };
        let kept = owed.saturating_add(spare);
        let back = kept.saturating_add(spare >> 2);
        Some(Self {
            stop: size.saturating_sub(kept),
            resume: size.saturating_sub(back),
        })
    }

    /// Whether the node is short with `used` bytes used, having been so
    /// (`was`) or not at the last look.
    pub(super) const fn short(self, used: u64, was: bool) -> bool {
        used >= if was { self.resume } else { self.stop }
    }

    /// How much may still be used.
    pub(super) const fn room(self, used: u64) -> u64 {
        self.stop.saturating_sub(used)
    }

    /// The bytes free of `space` at which the node stops.
    pub(super) const fn free_at_stop(self, space: Space) -> u64 {
        space.size.saturating_sub(self.stop)
    }
}

/// How long `room` bytes last at the least, within `least` and `most`.
pub(super) fn lasts(room: u64, (least, most): (Duration, Duration)) -> Duration {
    let micros = u128::from(room)
        .saturating_mul(1_000_000)
        .checked_div(u128::from(FASTEST))
        .and_then(|micros| u64::try_from(micros).ok())
        .unwrap_or(u64::MAX);
    Duration::from_micros(micros).clamp(least, most)
}
