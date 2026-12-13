//! Reads on any member (ADR-018): a member answers a read once it applied
//! everything the leader had committed when the read arrived. The leader
//! authorizes reads from its bounded local quorum-ack lease (with automatic
//! quorum-heartbeat fallback when stale or expired); followers ask the leader
//! for its read index over a kept peer link, then wait for their own applied
//! position to reach that index. While a member knows no leader (an election
//! under way, or the elected leader's first heartbeat not there yet), or
//! the one it asks does not answer or no longer leads, it asks again, as a
//! role change does (ADR-020). Reads that arrive while an ask is under way
//! share the next one, so a burst of reads costs one round trip.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::{LinearizerOption, Raft};
use tokio::sync::mpsc;

use super::Config;
use super::machine::Bridge;
use super::peer::{Link, read_index};
use super::wire::{self, Recipient};

/// Maximum age of a quorum acknowledgement accepted by a local lease read:
/// 400 ms leaves a 600 ms safety margin below `leader_lease` (`1_000 ms`, set
/// in `member`) while absorbing normal `100 ms` heartbeat cadence without
/// sending extra quorum heartbeats. When stale or absent, `OpenRaft`
/// broadcasts immediate heartbeats to confirm leadership (`ReadIndex`).
const LEASE_READ_MAX_AGE: Duration = Duration::from_millis(400);

/// Returns the linearizable read option used by both leader local reads and
/// replica `Request::ReadIndex` answers.
pub(super) fn read_option() -> LinearizerOption {
    LinearizerOption::new(Some(LEASE_READ_MAX_AGE), true)
}

/// How long a read looks for a leader that gives it a read index: one
/// known and answering, as a role change asks for one (ADR-020).
const LEADER: Duration = Duration::from_secs(5);
/// How long one ask waits for the leader's read index.
const ASK: Duration = Duration::from_secs(2);
/// How long a read waits before it asks again.
const AGAIN: Duration = Duration::from_millis(50);
/// How long a read waits for this member to apply through the read index.
const APPLY: Duration = Duration::from_secs(5);

/// Called once with whether the member may answer the read now.
pub type Current = Box<dyn FnOnce(bool) + Send>;

/// Hands reads to a member's reader; clones share it.
#[derive(Clone)]
pub struct Reader {
    reads: mpsc::UnboundedSender<Current>,
}

impl Reader {
    /// Calls `done` with `true` once this member applied everything the
    /// leader had committed when this call was made, or with `false` when
    /// that cannot be had: no leader known and answering within 5 s, or
    /// this member too far behind.
    pub fn when_current(&self, done: Current) {
        if let Err(returned) = self.reads.send(done) {
            (returned.0)(false);
        }
    }
}

/// Where a member's reads ask: its Raft, every member's Raft address, its
/// own id and the frame limit.
pub(super) struct Asking {
    pub(super) raft: Raft<Config, Bridge>,
    pub(super) peers: BTreeMap<u64, String>,
    pub(super) own: u64,
    pub(super) limit: u32,
}

/// The reader and the loop to run on the group's runtime.
pub(super) fn start(asking: Asking) -> (Reader, impl Future<Output = ()> + Send + 'static) {
    let (reads, waiting) = mpsc::unbounded_channel();
    (Reader { reads }, run(asking, waiting))
}

async fn run(asking: Asking, mut waiting: mpsc::UnboundedReceiver<Current>) {
    let group = wire::group_id(&asking.peers);
    let mut links: BTreeMap<u64, Link> = BTreeMap::new();
    while let Some(first) = waiting.recv().await {
        let mut batch = vec![first];
        while let Ok(next) = waiting.try_recv() {
            batch.push(next);
        }
        // Asked after every read of the batch arrived, so the answer
        // covers each of them.
        let current = match read_point(&asking, group, &mut links).await {
            Some(index) => {
                let already_applied = asking
                    .raft
                    .metrics()
                    .borrow_watched()
                    .last_applied
                    .is_some_and(|id| id.index >= index);
                if already_applied {
                    true
                } else {
                    asking
                        .raft
                        .wait(Some(APPLY))
                        .applied_index_at_least(Some(index), "a read on this member")
                        .await
                        .is_ok()
                }
            }
            None => false,
        };
        for done in batch {
            done(current);
        }
    }
}

/// The leader's read index: asked again while no leader is known, or the
/// one asked does not answer or no longer leads, for up to [`LEADER`].
async fn read_point(asking: &Asking, group: u64, links: &mut BTreeMap<u64, Link>) -> Option<u64> {
    let until = Instant::now().checked_add(LEADER)?;
    loop {
        let left = until.saturating_duration_since(Instant::now());
        if let Some(index) = ask(asking, (group, left), links).await {
            return Some(index);
        }
        if Instant::now() >= until {
            return None;
        }
        tokio::time::sleep(AGAIN).await;
    }
}

/// The read index of the leader this member knows within `left`: asked
/// over a link kept per leader, or this member's own when it leads. A kept
/// connection is dead once the leader's process restarted, and an exchange
/// that fails drops it, so a failure on one is asked again over a new one.
async fn ask(
    asking: &Asking,
    (group, left): (u64, Duration),
    links: &mut BTreeMap<u64, Link>,
) -> Option<u64> {
    let known = asking.raft.metrics().borrow_watched().current_leader;
    let leader = match known {
        Some(leader) => leader,
        None => {
            asking
                .raft
                .wait(Some(left))
                .metrics(
                    |metrics| metrics.current_leader.is_some(),
                    "a leader for a read",
                )
                .await
                .ok()?
                .current_leader?
        }
    };
    if leader == asking.own {
        let linearizer = asking
            .raft
            .get_local_read_linearizer(read_option())
            .await
            .ok()?;
        return Some(linearizer.read_log_id().index());
    }
    let address = asking.peers.get(&leader)?;
    let link = links.entry(leader).or_insert_with(|| {
        let recipient = Recipient {
            group,
            member: leader,
        };
        Link::to(address.clone(), recipient, asking.limit)
    });
    let kept = link.connected();
    let wait = ASK.min(left.max(AGAIN));
    match read_index(link, wait).await {
        Ok(index) => Some(index),
        Err(_) if kept => read_index(link, wait).await.ok(),
        Err(_) => None,
    }
}
