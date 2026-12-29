//! A member's snapshots (ADR-018 phase 3): a follower captures its machine
//! once enough entries were applied since its last snapshot, and a leader
//! keeps the newer one a follower took. A member whose disk is short does
//! so sooner, and then lets go of all its log the group can do without
//! (ADR-060).

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::{Raft, RaftMetrics};
use tokio::time::Instant;
use wf_ports::consensus::reserves::Left;

use super::super::Config;
use super::super::machine::Bridge;
use super::super::supplies::{Need, Supplies};
use super::super::transport::Transport;
use super::super::wire::Recipient;
use super::asking::links;
use super::fetch::Fetching;

/// How often a member looks whether it needs a snapshot.
const LOOK_EVERY: Duration = Duration::from_millis(200);
/// The least a member short of disk waits after a snapshot for one it takes
/// before its entries are due, and how many times as long as the last took.
const REST: Duration = Duration::from_secs(10);
const RESTS: u32 = 4;
/// The longest one is said to have taken: one asked for that never came is
/// not known from one that took that long.
const LONGEST: Duration = Duration::from_secs(60);

/// Whether a member that applied entries up to `applied`, with its newest
/// snapshot at `taken`, takes the next one when it takes one every `every`.
pub(super) const fn due(applied: u64, taken: u64, every: u64) -> bool {
    applied.saturating_sub(taken) >= every
}

/// When the last snapshot was asked for and in place, so that one taken
/// before its entries are due waits a while after it.
#[derive(Debug, Default)]
struct Last {
    /// When it was asked for, and the entry the one before it held, until
    /// it is in place.
    asked: Option<(Instant, u64)>,
    /// When something was last known of it.
    seen: Option<Instant>,
    took: Duration,
}

impl Last {
    /// One is asked for, the newest being that of entry `taken`.
    fn ask(&mut self, taken: u64) {
        let now = Instant::now();
        // Asked for again while it is written, it is the same one.
        self.asked.get_or_insert((now, taken));
        self.seen = Some(now);
    }

    /// The newest is that of entry `taken` now.
    fn at(&mut self, taken: u64) {
        if let Some((since, _)) = self.asked.filter(|(_, before)| taken > *before) {
            self.took = since.elapsed().min(LONGEST);
            self.asked = None;
            self.seen = Some(Instant::now());
        }
    }

    /// Whether one may be taken early now, as there is `need` of it: half
    /// the time goes into snapshots at the most while clients wait for one,
    /// and otherwise a fifth.
    fn over(&self, need: Need) -> bool {
        let rest = match need {
            Need::None => return false,
            Need::Soon => self.took.saturating_mul(RESTS).max(REST),
            Need::Now => self.took,
        };
        self.seen.is_none_or(|seen| seen.elapsed() >= rest)
    }
}

/// The last entry a member short of disk drops its log up to, if that is
/// past what it dropped: its snapshot's, and one that leads keeps what a
/// member that has room, as it said `lately`, does not hold yet. One that
/// has none, or says nothing, takes a snapshot once it does.
fn lets_go(metrics: &RaftMetrics<Config>, own: u64, lately: &BTreeMap<u64, Left>) -> Option<u64> {
    let snapshot = metrics.snapshot.as_ref()?.index;
    let held = |member: &u64| {
        let matched = metrics.replication.as_ref()?.get(member)?.as_ref()?;
        Some(matched.index)
    };
    let taking = lately.iter().filter(|(_, left)| left.room != Some(0));
    let missed = (metrics.current_leader == Some(own))
        .then(|| taking.map(|(member, _)| held(member).unwrap_or(0)).min())
        .flatten();
    let upto = missed.map_or(snapshot, |held| held.min(snapshot));
    let purged = metrics.purged.as_ref().map(|purged| purged.index);
    (Some(upto) > purged).then_some(upto)
}

/// Takes snapshots on member `own` of `peers` once `every` entries were
/// applied since its last one, or sooner while `supplies` says that a disk
/// needs it. A follower captures its machine, if its disk has room for that;
/// a leader's shards are ahead of the log, so a leader keeps the newer
/// snapshot a follower took instead (one of entries it applied), and
/// `OpenRaft` drops its log behind it as a follower's. It asks over one
/// kept link per other member, so asking every few hundred milliseconds
/// opens no new connections.
pub(super) async fn snapshots<T: Transport>(
    (raft, bridge): (Raft<Config, Bridge>, Bridge),
    (peers, own, limit): (BTreeMap<u64, String>, Recipient, u32),
    (every, transport): (u64, T),
    supplies: Arc<Supplies>,
) {
    if every == 0 {
        return;
    }
    let mut links = links((peers, own, limit), &transport);
    let store = bridge.store();
    // The last index fetched, so its build is not fetched again.
    let mut fetched = 0;
    // The member fetched from last and the copies of its parts held.
    let mut fetching = Fetching::default();
    let mut last = Last::default();
    loop {
        tokio::time::sleep(LOOK_EVERY).await;
        let (leads, applied, taken, purge) = {
            let metrics = raft.metrics();
            let metrics = metrics.borrow_watched();
            let short = supplies.needs() != Need::None;
            (
                metrics.current_leader == Some(own.member),
                metrics.last_applied.map_or(0, |log_id| log_id.index),
                metrics.snapshot.map_or(0, |log_id| log_id.index),
                short.then(|| lets_go(&metrics, own.member, &supplies.lately())),
            )
        };
        if let Some(upto) = purge.flatten()
            && raft.trigger().purge_log(upto).await.is_err()
        {
            return;
        }
        last.at(taken);
        let early = applied > taken && last.over(supplies.needed());
        if !due(applied, taken, every) && !early {
            continue;
        }
        if leads && !bridge.has_offered() {
            let Some(snapshot) = fetching
                .fetch(
                    &mut links,
                    (taken.max(fetched), applied),
                    (&store, &supplies),
                )
                .await
            else {
                continue;
            };
            fetched = snapshot.meta.last_log_id.map_or(0, |log_id| log_id.index);
            bridge.offer(snapshot);
        } else if !leads && !supplies.may_write_own() {
            // One that does not fit would stop the member (ADR-046).
            continue;
        }
        last.ask(taken);
        if raft.trigger().snapshot().await.is_err() {
            return;
        }
    }
}
