//! What a claim would rather take (ADR-050).

use super::Partition;

/// Partitions a claim takes Flows from before others of its scope, among
/// Flows of one priority that fell due less than a window apart.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Preference {
    /// Best first, none twice.
    pub partitions: Vec<Partition>,
    /// The window: no Flow is passed over for one that fell due this long
    /// after it, or longer.
    pub window_ms: u64,
    /// When the first window starts: when the oldest Flow the claim may take
    /// fell due, on whichever shard it is. A node sets it for a claim over
    /// several shards; a shard that is not told starts at its own oldest.
    pub from_ms: Option<u64>,
}

impl Preference {
    /// Most partitions one claim prefers.
    pub const MAX_PARTITIONS: usize = 16;
    /// The window of a claim that names none.
    pub const DEFAULT_WINDOW_MS: u64 = 60_000;
    /// The longest window.
    pub const MAX_WINDOW_MS: u64 = 0xFFFF_FFFF;

    /// When the first window starts for a claim that finds its oldest Flow due
    /// at `oldest_ms`.
    #[must_use]
    pub fn start(&self, oldest_ms: u64) -> u64 {
        self.from_ms.map_or(oldest_ms, |from| from.min(oldest_ms))
    }

    /// The window a Flow due at `due_ms` is in when the first starts at
    /// `start_ms`. Every Flow of a window goes before those of the next.
    #[must_use]
    pub fn window(&self, start_ms: u64, due_ms: u64) -> u64 {
        due_ms
            .saturating_sub(start_ms)
            .checked_div(self.window_ms)
            .unwrap_or(0)
    }
}
