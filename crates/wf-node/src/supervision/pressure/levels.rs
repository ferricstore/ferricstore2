//! At what level of a thing that fills up the node stops taking new Flows,
//! then more and more of the rest, when it takes each again, and how soon it
//! looks again (ADR-054, ADR-056, ADR-057).

use std::time::Duration;

use wf_storage::usage::Space;

use super::{KeepFree, Level};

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
/// What is still kept at the levels after, in percent of what is where memory
/// is full (ADR-057): close to each other, as what is under way takes tens of
/// MiB at once however little is left.
const SLOW_PERCENT: u64 = 90;
const SPENT_PERCENT: u64 = 80;
const END_PERCENT: u64 = 70;
/// How far memory falls below each of these before it is past it.
const LAST_BACK_PERCENT: u64 = 1;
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

/// What the log leaves free of a disk of `size` bytes whose next snapshot
/// takes `snapshot`: room for that and for what the shards give the log at
/// once. Who says what to `keep` free may say less.
pub(super) fn reserve(keep: KeepFree, size: u64, snapshot: u64) -> u64 {
    match keep {
        KeepFree::Nothing => 0,
        KeepFree::Bytes(bytes) => bytes.min(snapshot),
        KeepFree::AsNeeded => snapshot.saturating_add(spare(size) >> 4),
    }
}

/// What another member's entries leave free of a disk of `size` bytes even
/// when no snapshot would free any: enough for all that is on its way there.
/// Who says what to `keep` free may say less.
pub(super) fn least(keep: KeepFree, size: u64) -> u64 {
    let least = spare(size) >> 4;
    match keep {
        KeepFree::Nothing => 0,
        KeepFree::Bytes(bytes) => bytes.min(least),
        KeepFree::AsNeeded => least,
    }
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
    /// Those of the next that are written already.
    pub(super) unfinished: u64,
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
    /// The bytes on their way there: the disk has them free yet.
    pub(super) waiting: u64,
}

impl Owed {
    /// The next snapshot: what the last one holds and the log did since, and
    /// no more than there is in memory.
    fn next(self) -> u64 {
        let since = self.snapshot.saturating_add(self.log);
        self.held.map_or(since, |held| held.min(since))
    }

    /// What the next snapshot takes of the disk while it is written.
    pub(super) fn for_snapshot(self) -> u64 {
        let next = self.next();
        next.saturating_add(next.saturating_sub(self.room))
    }

    /// What it still takes: what is written of it is not free any more.
    pub(super) fn rest_of_snapshot(self) -> u64 {
        let written = self.unfinished.min(self.next());
        self.for_snapshot().saturating_sub(written)
    }

    /// The bytes it writes. A Flow that finishes is written to its cold file
    /// and is not in the snapshot after, so that is the same bytes; a value
    /// on disk is in no snapshot, and is written once more.
    pub(super) fn bytes(self) -> u64 {
        self.rest_of_snapshot().saturating_add(self.values)
    }

    /// Whether a log as long as this is let go early on a disk of `size` bytes
    /// that is short: a group's member takes its snapshots by entries, which
    /// may be of any size, and what is free past the next one is soon gone.
    pub(super) fn logged_much(self, size: u64) -> bool {
        self.log >= spare(size) >> 2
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

/// Where one level of a thing that fills up begins, in bytes used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Step {
    /// From here on the node is at it.
    from: u64,
    /// Below here it no longer is.
    until: u64,
}

impl Step {
    /// Begins with `kept` bytes of `size` left, and ends with `back` more.
    fn keeping(size: u64, kept: u64, back: u64) -> Self {
        let from = size.saturating_sub(kept);
        let until = from.saturating_sub(back);
        Self { from, until }
    }

    /// Whether it is reached with `used` bytes used, having been so (`was`)
    /// or not at the last look.
    const fn reached(self, used: u64, was: bool) -> bool {
        used >= if was { self.until } else { self.from }
    }
}

/// The levels of one thing that fills up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Levels {
    short: Step,
    full: Step,
    slow: Step,
    spent: Step,
    end: Step,
    /// From here on nothing at all goes ahead but what finishes Flows.
    last: u64,
}

impl Levels {
    /// The levels of a process that may hold `limit` bytes.
    pub(super) fn memory(limit: u64) -> Self {
        let step = |kept, back| Step::keeping(limit, kept, percent(limit, back));
        let short = kept(limit);
        // What is between the two is for the Flows it has.
        let least = LEAST_FULL.min(percent(short, MOST_FULL_PERCENT));
        let full = percent(short, FULL_PERCENT).max(least);
        let end = percent(full, END_PERCENT);
        Self {
            short: step(short, MEMORY_BACK_PERCENT),
            full: step(full, FULL_BACK_PERCENT),
            slow: step(percent(full, SLOW_PERCENT), LAST_BACK_PERCENT),
            spent: step(percent(full, SPENT_PERCENT), LAST_BACK_PERCENT),
            end: step(end, LAST_BACK_PERCENT),
            last: limit.saturating_sub(end >> 1),
        }
    }

    /// The levels of a disk of `size` bytes: as much stays free as `keep`
    /// says, or as the node needs to finish the Flows it has: the `owed`
    /// bytes and those of its log until a snapshot lets it go. Of these last
    /// half are left where it is full, and half of the rest at each level
    /// after: the next snapshot fits whatever level it is at.
    pub(super) fn disk(keep: KeepFree, size: u64, owed: u64) -> Option<Self> {
        let (owed, spare) = match keep {
            KeepFree::Nothing => return None,
            KeepFree::Bytes(bytes) => (0, bytes),
            KeepFree::AsNeeded => (owed, spare(size)),
        };
        let step = |halved: u32| {
            let spare = spare >> halved;
            Step::keeping(size, owed.saturating_add(spare), spare >> 2)
        };
        Some(Self {
            short: step(0),
            full: step(1),
            slow: step(2),
            spent: step(3),
            end: step(4),
            last: step(5).from,
        })
    }

    const fn step(self, level: Level) -> Step {
        match level {
            Level::Short => self.short,
            Level::Full => self.full,
            Level::Slow => self.slow,
            Level::Spent => self.spent,
            Level::End => self.end,
        }
    }

    /// The level reached with `used` bytes used; `was` is that of the last
    /// look.
    pub(super) fn reached(self, used: u64, was: Option<Level>) -> Option<Level> {
        Level::ALL
            .into_iter()
            .rev()
            .find(|level| self.step(*level).reached(used, was >= Some(*level)))
    }

    /// The bytes used from which on nothing goes ahead any more but what
    /// finishes Flows: half of what is left at the last level.
    pub(super) const fn last(self) -> u64 {
        self.last
    }

    /// How much may still be used until the node takes no new Flows.
    pub(super) const fn room(self, used: u64) -> u64 {
        self.short.from.saturating_sub(used)
    }

    /// How much until it is past `level`, or at the first with none.
    pub(super) fn until_next(self, used: u64, level: Option<Level>) -> u64 {
        let next = Level::ALL.into_iter().find(|next| Some(*next) > level);
        next.map_or(u64::MAX, |next| self.step(next).from.saturating_sub(used))
    }

    /// The bytes left of `size` where `level` begins.
    pub(super) const fn left_at(self, level: Level, size: u64) -> u64 {
        size.saturating_sub(self.step(level).from)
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
