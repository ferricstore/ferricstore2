//! At what level of a thing that fills up the node stops taking new Flows,
//! when it takes them again, and how soon it looks again (ADR-054).

use std::time::Duration;

use wf_storage::usage::Space;

use super::KeepFree;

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
/// What the log takes before the next snapshot lets it go.
const LOG_BYTES: u64 = 512 * MIB;

/// Bytes a second a node may take of memory or disk at most.
const FASTEST: u64 = 4 * 1024 * MIB;

/// Bytes of big values a shard has on their way to disk at most.
const MOST_SENDING: usize = 64 * 1024 * 1024;
/// The part of the memory all shards' may take together.
const SENDING_PART: u64 = 16;

/// The bytes of big values each of `shards` shards may have on their way to
/// disk in a process that may hold `limit` bytes.
pub(super) fn sending(limit: Option<u64>, shards: u16) -> usize {
    let part = limit.and_then(|limit| {
        let each = SENDING_PART.checked_mul(u64::from(shards.max(1)))?;
        usize::try_from(limit.checked_div(each)?).ok()
    });
    part.map_or(MOST_SENDING, |part| part.min(MOST_SENDING))
}

fn percent(of: u64, percent: u64) -> u64 {
    of.checked_div(100).unwrap_or(0).saturating_mul(percent)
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
        let kept = percent(limit, MEMORY_PERCENT)
            .max(LEAST_MEMORY)
            .min(percent(limit, MOST_PERCENT));
        let stop = limit.saturating_sub(kept);
        let resume = stop.saturating_sub(percent(limit, MEMORY_BACK_PERCENT));
        Self { stop, resume }
    }

    /// The levels of a disk of `size` bytes: as much stays free as `keep`
    /// says, or as the node needs to finish the Flows it has, whose newest
    /// snapshot takes `snapshot` bytes. Each Flow that finishes is written
    /// once more, and so is the next snapshot, before the last one goes.
    pub(super) fn disk(keep: KeepFree, size: u64, snapshot: u64) -> Option<Self> {
        let kept = match keep {
            KeepFree::Nothing => return None,
            KeepFree::Bytes(bytes) => bytes,
            KeepFree::AsNeeded => snapshot
                .saturating_mul(2)
                .saturating_add(LOG_BYTES)
                .min(percent(size, MOST_PERCENT)),
        };
        let back = kept.saturating_add(kept >> 2);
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
