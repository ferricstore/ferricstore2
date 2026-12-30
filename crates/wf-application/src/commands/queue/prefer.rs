//! What a claim would rather take (ADR-050, ADR-066).

use super::Partition;

/// Partitions and states a claim takes Flows from before others of its scope,
/// among Flows of one priority that fell due less than a window apart.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Preference {
    /// Best first, none twice.
    pub partitions: Vec<Partition>,
    /// Best first, none twice (ADR-066). Among Flows whose partitions rank
    /// alike, those of these states go before others.
    pub states: Vec<Vec<u8>>,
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
    /// Most states one claim prefers.
    pub const MAX_STATES: usize = 16;
    /// Most partitions times states a claim that prefers both names.
    pub const MAX_PAIRS: usize = 64;
    /// The rank of a Flow the claim does not prefer: after all others.
    pub const REST: u8 = u8::MAX;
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

    /// Where the claim ranks `state`: its place in the list.
    #[must_use]
    pub fn state_rank(&self, state: &[u8]) -> Option<u8> {
        let mut named = self.states.iter().take(Self::MAX_STATES).zip(0_u8..);
        named.find_map(|(name, rank)| (name == state).then_some(rank))
    }

    /// The rank of a Flow whose partition and state are at these places in the
    /// claim's lists: by partition, then by state. The lower goes first among
    /// the Flows of a window; with neither preferred it is [`Self::REST`].
    #[must_use]
    pub fn rank(&self, partition: Option<u8>, state: Option<u8>) -> u8 {
        if partition.is_none() && state.is_none() {
            return Self::REST;
        }
        let last =
            |listed: usize, most: usize| u8::try_from(listed.min(most)).unwrap_or(Self::REST);
        let partitions = last(self.partitions.len(), Self::MAX_PARTITIONS);
        let states = last(self.states.len(), Self::MAX_STATES);
        partition
            .unwrap_or(partitions)
            .saturating_mul(states.saturating_add(1))
            .saturating_add(state.unwrap_or(states))
            .min(Self::REST.saturating_sub(1))
    }
}
