//! Finished Flows on disk when the node opens (ADR-016): every shard shares
//! one cold store and its writer thread. Before replay the node removes the
//! cold files written after the last snapshot, which replay writes again;
//! after it, it waits for replay's finished Flows to reach disk, then
//! removes the files no stub names any more (emptied by retention).

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use wf_storage::cold::{ColdQueue, ColdStore};
use wf_storage::usage::Space;

use crate::supervision::pressure::{Pressure, roomy};
use crate::supervision::shard::state::ShardState;

use super::{NodeError, QueueNodeConfig};

/// How long an opening node waits for replay's finished Flows to reach
/// disk before it goes on.
pub(super) const SETTLE: Duration = Duration::from_secs(60);

/// The cold store and one empty state per shard using it, all told by one
/// [`Pressure`] what memory the node has.
pub(super) fn shards(
    directory: &Path,
    config: &QueueNodeConfig,
) -> Result<(Arc<ColdStore>, Vec<ShardState>), NodeError> {
    let cold = ColdStore::open(&directory.join("cold")).map_err(|_| NodeError::Cold)?;
    let queue = Arc::new(ColdQueue::spawn(&cold).map_err(|_| NodeError::Thread)?);
    let pressure = Arc::new(Pressure::new(&config.guard, config.shards));
    let states = (0..config.shards)
        .map(|_| {
            let mut state = ShardState::new(
                config.retention_ms,
                (
                    Arc::clone(&cold),
                    Arc::clone(&queue),
                    (config.kept_memory_bytes, config.value_disk_after),
                ),
            );
            state.share_pressure(Arc::clone(&pressure));
            state.keep_within(config.append_bytes());
            state
        })
        .collect();
    Ok((cold, states))
}

/// Whether the disk of the cold files in `directory` has room for more of
/// them while there may be some that go; it has where that cannot be told.
pub(super) fn has_room(directory: &Path) -> bool {
    Space::of(directory).is_none_or(roomy)
}

/// Removes the cold files the loaded snapshot does not name; returns those
/// it does. Replay reads no other and writes what was in them again, so they
/// go before it does.
pub(super) fn sweep(cold: &ColdStore) -> Result<HashSet<u64>, NodeError> {
    let named = cold.held();
    cold.remove_unreferenced(&named, &named)
        .map_err(|_| NodeError::Cold)?;
    Ok(named)
}

/// Moves replay's finished Flows to disk and removes cold files no stub
/// names; those the loaded snapshot names (`named`) wait for the next
/// snapshot when the store keeps them for snapshots.
pub(super) fn tidy(
    cold: &ColdStore,
    states: &mut [ShardState],
    named: &HashSet<u64>,
) -> Result<(), NodeError> {
    for state in states.iter_mut() {
        state.cool();
    }
    let mut referenced = HashSet::new();
    for state in states.iter_mut() {
        state.settle_noted_by(None, SETTLE);
        referenced.extend(state.cold_files());
    }
    cold.remove_unreferenced(&referenced, named)
        .map_err(|_| NodeError::Cold)
}

#[cfg(test)]
mod tests;
