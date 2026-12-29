//! A member's own newest snapshot, for a leader that asks for it (ADR-018
//! phase 3).

use openraft::storage::RaftStateMachine;
use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::{Raft, Snapshot};
use wf_ports::consensus::log::SnapshotSource;

use super::super::super::snapshot::{Stored, aside};
use super::super::super::wire::Response;
use super::super::parted::InlineParted;
use super::Config;

/// Whether a snapshot whose last index is `index` answers a request for
/// one past `after` and at most `upto`.
pub(in super::super) fn wanted(index: Option<u64>, after: u64, upto: u64) -> bool {
    index.is_some_and(|index| index > after && index <= upto)
}

/// This member's newest snapshot if its last index is past `after` and at
/// most `upto`: its metadata and length, then its bytes as stored, the
/// parts the asker holds copies of (`held`) named only (ADR-023); its index
/// is looked up first, so a request it declines copies nothing.
pub(super) async fn own_newest<SM>(
    raft: &Raft<Config, SM>,
    (after, upto): (u64, u64),
    held: Vec<u64>,
) -> (Response, Option<Box<dyn SnapshotSource>>)
where
    SM: RaftStateMachine<Config, SnapshotData = Stored>,
{
    let taken = raft.metrics().borrow_watched().snapshot;
    if !wanted(taken.map(|log_id| log_id.index), after, upto) {
        return (Response::Newest(None), None);
    }
    let snapshot = match raft.get_snapshot().await {
        Ok(snapshot) => snapshot.filter(|snapshot| {
            let index = snapshot.meta.last_log_id.map(|log_id| log_id.index);
            wanted(index, after, upto)
        }),
        Err(error) => return (Response::Failed(error.to_string()), None),
    };
    let Some(Snapshot { meta, snapshot }) = snapshot else {
        return (Response::Newest(None), None);
    };
    let blocks = snapshot.store().blocks();
    match aside(blocks, move || open_parted(&snapshot, &held)).await {
        Ok(source) => (
            Response::Newest(Some((meta, source.length()))),
            Some(source),
        ),
        Err(error) => (Response::Failed(error.to_string()), None),
    }
}

/// `stored` as stored, or as inline items when its store keeps no parts.
fn open_parted(stored: &Stored, held: &[u64]) -> std::io::Result<Box<dyn SnapshotSource>> {
    let parted = stored
        .store()
        .open_parted(stored.id(), held)
        .map_err(std::io::Error::other)?;
    match parted {
        Some(source) => Ok(source),
        None => Ok(Box::new(InlineParted::new(stored.open()?)?)),
    }
}
