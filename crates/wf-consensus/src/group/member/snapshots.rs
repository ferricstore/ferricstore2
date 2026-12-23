//! A member's snapshots (ADR-018 phase 3): a follower captures its machine
//! once enough entries were applied since its last snapshot, and a leader
//! keeps the newer one a follower took.

use std::collections::BTreeMap;
use std::time::Duration;

use openraft::Raft;
use openraft::type_config::async_runtime::watch::WatchReceiver;

use super::super::machine::Bridge;
use super::super::transport::Transport;
use super::super::wire::Recipient;
use super::super::{Config, Link};
use super::fetch::Fetching;

/// Whether a member that applied entries up to `applied`, with its newest
/// snapshot at `taken`, takes the next one when it takes one every `every`.
pub(super) const fn due(applied: u64, taken: u64, every: u64) -> bool {
    applied.saturating_sub(taken) >= every
}

/// Takes snapshots on member `own` of `peers` once `every` entries were
/// applied since its last one. A follower captures its machine; a
/// leader's shards are ahead of the log, so a leader keeps the newer
/// snapshot a follower took instead (one of entries it applied), and
/// `OpenRaft` drops its log behind it as a follower's. It asks over one
/// kept link per other member, so asking every few hundred milliseconds
/// opens no new connections.
pub(super) async fn snapshots<T: Transport>(
    (raft, bridge): (Raft<Config, Bridge>, Bridge),
    (peers, own, limit): (BTreeMap<u64, String>, Recipient, u32),
    (every, transport): (u64, T),
) {
    if every == 0 {
        return;
    }
    let mut links: Vec<Link<T>> = peers
        .into_iter()
        .filter(|(member, _)| *member != own.member)
        .map(|(member, address)| {
            let recipient = Recipient { member, ..own };
            Link::to(transport.clone(), address, recipient, limit)
        })
        .collect();
    let store = bridge.store();
    // The last index fetched, so its build is not fetched again.
    let mut fetched = 0;
    // The member fetched from last and the copies of its parts held.
    let mut fetching = Fetching::default();
    loop {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let (leads, applied, taken) = {
            let metrics = raft.metrics();
            let metrics = metrics.borrow_watched();
            (
                metrics.current_leader == Some(own.member),
                metrics.last_applied.map_or(0, |log_id| log_id.index),
                metrics.snapshot.map_or(0, |log_id| log_id.index),
            )
        };
        if !due(applied, taken, every) {
            continue;
        }
        if leads && !bridge.has_offered() {
            let Some(snapshot) = fetching
                .fetch(&mut links, (taken.max(fetched), applied), &store)
                .await
            else {
                continue;
            };
            fetched = snapshot.meta.last_log_id.map_or(0, |log_id| log_id.index);
            bridge.offer(snapshot);
        }
        if raft.trigger().snapshot().await.is_err() {
            return;
        }
    }
}
