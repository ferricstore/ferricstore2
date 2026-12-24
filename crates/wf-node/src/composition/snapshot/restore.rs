//! Restoring the stubs of the stub files a snapshot names (ADR-021).

use std::collections::HashMap;

use wf_storage::cold::Location;
use wf_storage::snapshot::files::stubs::StubFiles;

use crate::supervision::shard::image;
use crate::supervision::shard::state::ShardState;

use super::super::NodeError;
use super::super::router::shard_index;
use super::load::state_for;

/// The stubs a snapshot lists as gone, by the shard that listed them (its
/// index in the snapshot), removal and cold location, and how many of each: a
/// cold file's id is used again once the highest files were deleted before a
/// restart, so a stub that left and a Flow that finished since can share both,
/// and so can the stubs of two shards.
pub(super) type Gone = HashMap<(usize, u64, Location), usize>;

/// Restores every stub of the named stub files except those gone: removed
/// before the earliest removal their shard (by the snapshot's `count`) had
/// scheduled, or listed as gone by that shard, each listing for one stub, the
/// first in the stub files with that removal and location (the one that left
/// was listed before the Flow that took its place). Each stub it skips is
/// listed as gone by the shard it now belongs to, as a later snapshot may name
/// its file under a lower earliest removal (ADR-021).
pub(super) fn restore_stubs(
    states: &mut [ShardState],
    (count, shards): (u16, u16),
    (lows, gone): (&[u64], &mut Gone),
    (stubs, named): (&StubFiles, &[(u64, u64)]),
) -> Result<(), NodeError> {
    for &(hour, length) in named {
        let whole = stubs.read(hour, length, |chunk| {
            for stub in image::listed::stubs(chunk) {
                let stub = stub.ok_or(NodeError::SnapshotImage)?;
                restore_stub(states, (count, shards), (lows, &mut *gone), stub)?;
            }
            Ok::<_, NodeError>(())
        })?;
        if !whole {
            return Err(NodeError::SnapshotImage);
        }
    }
    Ok(())
}

fn restore_stub(
    states: &mut [ShardState],
    (count, shards): (u16, u16),
    (lows, gone): (&[u64], &mut Gone),
    stub: image::StubImage,
) -> Result<(), NodeError> {
    let index = shard_index(&stub.partition, count).ok_or(NodeError::SnapshotImage)?;
    let low = lows.get(index).ok_or(NodeError::SnapshotImage)?;
    let state = state_for(states, &stub.partition, shards)?;
    // A stub below its shard's earliest removal was never listed as gone by
    // it, so it takes no listing; the others take one of their own shard's.
    if stub.removal < *low || spend(gone, (index, stub.removal, stub.location)) {
        // Still in a named file: listed as gone again, so that a snapshot
        // that schedules an earlier removal does not restore it.
        state.stub_gone(stub.removal, stub.location);
    } else {
        state.restore_stub(stub).ok_or(NodeError::SnapshotImage)?;
    }
    Ok(())
}

/// Takes one listing of a stub gone with this shard, removal and location,
/// when one is left.
fn spend(gone: &mut Gone, identity: (usize, u64, Location)) -> bool {
    let Some(count) = gone.get_mut(&identity) else {
        return false;
    };
    *count = count.saturating_sub(1);
    if *count == 0 {
        gone.remove(&identity);
    }
    true
}
