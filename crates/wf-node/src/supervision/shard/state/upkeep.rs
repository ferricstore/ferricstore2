//! A shard gives memory back while it idles (ADR-025 addendum, 13 Dec).
//!
//! A snapshot compacts the hot slab and prunes the empty indexes, but a leader
//! takes none (ADR-022, ADR-023): after a burst its slab kept the burst's slots
//! for as long as one Flow created late stayed live. So the idle branch of the
//! shard loop calls [`ShardState::upkeep`], which compacts a sparse slab and
//! prunes grown or mostly empty indexes on an O(1) trigger, at most once per
//! cooldown, and only while no cold work is in flight.
//!
//! Compaction moves live entries, so every `SlotId` held outside the slab must
//! follow: the only holders are the hot map (rewritten by `Records::compact`)
//! and the due queues (rewritten by the closure below); the candidates of a
//! claim are transient and cleared first. Everything else is keyed by `Key`.

use super::ShardState;

#[cfg(test)]
mod tests;

/// Slots a slab must reserve before upkeep looks at compacting it (about
/// 2 MiB of slots).
const COMPACT_FLOOR_SLOTS: usize = 4_096;
/// Index buckets below which pruning is not worth a walk.
const INDEX_FLOOR: usize = 1_024;
/// Least time between two compactions, and between two index prunes.
const COOLDOWN_MS: u64 = 5_000;

/// What upkeep remembers between idle ticks.
pub(super) struct Upkeep {
    compacted_at: Option<u64>,
    pruned_at: Option<u64>,
    stubs_shrunk_at: Option<u64>,
    /// When it last dropped the partitions claims stopped preferring.
    forgot_at: Option<u64>,
    /// Buckets the indexes held right after the last prune.
    pub(super) index_len: usize,
    /// Slots the slab must reserve to count as sparse.
    floor: usize,
    /// Buckets the indexes must hold before they count as grown.
    index_floor: usize,
    #[cfg(test)]
    compactions: u32,
    #[cfg(test)]
    prunes: u32,
}

impl Default for Upkeep {
    fn default() -> Self {
        Self {
            compacted_at: None,
            pruned_at: None,
            stubs_shrunk_at: None,
            forgot_at: None,
            index_len: 0,
            floor: COMPACT_FLOOR_SLOTS,
            index_floor: INDEX_FLOOR,
            #[cfg(test)]
            compactions: 0,
            #[cfg(test)]
            prunes: 0,
        }
    }
}

/// Shrinks an oversized hash map via `shrink_to` directly, avoiding hashbrown's
/// tombstone blind spot where `HashMap::capacity()` (`len + growth_left`) looks
/// small even while the backing bucket table remains large.
///
/// Empty maps free their backing table (`shrink_to(0)`). Non-empty maps ask for
/// `max(2 * len, 32)`, which compares directly against the actual bucket count
/// inside hashbrown: healthy maps are an O(1) no-op, while oversized tables
/// (with or without tombstones) shrink to at most ~2x target.
pub(super) fn shrink_map<K: Eq + std::hash::Hash, V>(map: &mut super::Map<K, V>) {
    let len = map.len();
    let target = if len == 0 {
        0
    } else {
        len.saturating_mul(2).max(32)
    };
    map.shrink_to(target);
}

/// Whether `cooldown` has passed since `at`, if ever.
fn cooled(at: Option<u64>, now: u64) -> bool {
    at.is_none_or(|at| now.saturating_sub(at) >= COOLDOWN_MS)
}

impl ShardState {
    /// Releases open handles of cold files the store deleted (one atomic load
    /// when nothing was deleted).
    pub(crate) fn release_stale_cold_files(&mut self) {
        self.cold.reader.borrow_mut().release_stale();
    }

    /// Gives memory back at `now`, a tick of an idle shard with no cold work
    /// in flight: compacts the hot slab when it reserves more than four slots
    /// per live Flow, shrinks the map of stubs when it reserves more than four
    /// per stub, and prunes the indexes when their buckets doubled since
    /// the last prune or outnumber the Flows four to one. Each at most once per
    /// cooldown, so a shard with churn never spends its time here, and each
    /// costs one walk of what it gives back, on the shard thread. It also lets
    /// go of the open handles of cold files the store deleted, on every tick,
    /// and once per cooldown of the partitions claims stopped preferring.
    pub(crate) fn upkeep(&mut self, now: u64) {
        // A deleted cold file stays on disk while a handle to it is open: let
        // go of those on every tick (one atomic load when none was deleted).
        self.release_stale_cold_files();
        if cooled(self.upkeep.forgot_at, now) {
            self.preferred.forget_unused(now);
            self.upkeep.forgot_at = Some(now);
        }
        let compact =
            self.records.slab_sparse(self.upkeep.floor) && cooled(self.upkeep.compacted_at, now);
        let prune = self.indexes_grown() && cooled(self.upkeep.pruned_at, now);
        let stubs = self.records.stubs_sparse(self.upkeep.floor)
            && cooled(self.upkeep.stubs_shrunk_at, now);
        if !compact && !prune && !stubs {
            return;
        }
        if prune {
            self.prune_indexes();
            self.upkeep.index_len = self.index_len();
            self.upkeep.pruned_at = Some(now);
            #[cfg(test)]
            {
                self.upkeep.prunes = self.upkeep.prunes.saturating_add(1);
            }
        }
        if compact {
            self.compact_slab();
            self.upkeep.compacted_at = Some(now);
            #[cfg(test)]
            {
                self.upkeep.compactions = self.upkeep.compactions.saturating_add(1);
            }
        }
        if stubs {
            self.records.shrink_stubs();
            self.upkeep.stubs_shrunk_at = Some(now);
        }
        self.shrink_scratch();
    }

    /// Lets a small shard compact and prune: no slab or index floor.
    #[cfg(test)]
    pub(super) const fn lower_upkeep_floors(&mut self) {
        self.upkeep.floor = 0;
        self.upkeep.index_floor = 0;
    }

    /// How many compactions and index prunes upkeep has run.
    #[cfg(test)]
    pub(super) const fn upkeep_counts(&self) -> (u32, u32) {
        (self.upkeep.compactions, self.upkeep.prunes)
    }

    /// Drops empty inner maps left by transient queue drains, compacts the
    /// hot entry slab and updates any relocated queue slot ids, shrinks
    /// scratch buffers, and gives back numbers of partitions no Flow is in any
    /// more: every Flow, hot or on disk, is in the catalog under its
    /// partition's number. A snapshot or export calls this.
    pub(super) fn prune_empty_indexes(&mut self) {
        self.prune_indexes();
        self.compact_slab();
        self.records.shrink_stubs();
        self.shrink_scratch();
        self.upkeep.index_len = self.index_len();
    }

    /// Buckets the indexes hold: catalog buckets, leased buckets and queues,
    /// each counted in O(1).
    pub(super) fn index_len(&self) -> usize {
        self.catalog
            .bucket_count()
            .saturating_add(self.leased_by_bucket.len())
            .saturating_add(self.queues.len())
    }

    /// Whether the indexes doubled since the last prune (past a floor), or
    /// hold more than four buckets per Flow: the first catches growth, the
    /// second a shard whose Flows all expired without the indexes growing.
    fn indexes_grown(&self) -> bool {
        let len = self.index_len();
        let floor = self.upkeep.index_floor;
        let doubled = floor.max(self.upkeep.index_len.saturating_mul(2));
        let crowded = floor.max(self.records.len().saturating_mul(4));
        len > doubled || len > crowded
    }

    /// Drops what the indexes hold for nothing: empty queues, buckets and
    /// postings, and the numbers of partitions no Flow is in.
    fn prune_indexes(&mut self) {
        self.queues.retain(|_, due| !due.is_empty());
        shrink_map(&mut self.queues);
        self.catalog.prune_empty();
        self.attr_index.prune_empty();
        self.leased_by_bucket.retain(|_, count| *count > 0);
        shrink_map(&mut self.leased_by_bucket);
        self.partitions.keep_only(
            self.catalog
                .keys()
                .map(|&(_, _, part)| part)
                .chain(self.freed.active_part_ids()),
        );
    }

    /// Compacts the hot slab, moving each queue's slot id with its Flow.
    fn compact_slab(&mut self) {
        // Holds slot ids only inside a claim and is empty at rest; made
        // explicit before any slot moves.
        self.claim_scratch.clear();
        let queues = &mut self.queues;
        self.records.compact(|_, new_slot, entry| {
            if let Some((queue, qslot)) = Self::queue_slot(entry)
                && let Some(due) = queues.get_mut(&queue)
            {
                let _ = due.replace(&qslot, new_slot);
            }
        });
    }

    /// Gives back scratch buffers a burst grew.
    fn shrink_scratch(&mut self) {
        if self.claim_scratch.capacity() > 64 {
            self.claim_scratch.clear();
            self.claim_scratch.shrink_to_fit();
        }
        if self.token_scratch.capacity() > 128 {
            self.token_scratch.clear();
            self.token_scratch.shrink_to_fit();
        }
        self.cold.reader.borrow_mut().clear_scratch();
    }
}
