//! Reads on any member (ADR-018): a member answers a read once it applied
//! everything the leader had committed when the read arrived. The leader
//! first confirms with a quorum that it still leads (`ReadPolicy::ReadIndex`);
//! followers ask the leader for its read index over a kept peer link, then
//! wait for their own applied position to reach that index. While a member knows no leader (an election
//! under way, or the elected leader's first heartbeat not there yet), or
//! the one it asks does not answer or no longer leads, it asks again, as a
//! role change does (ADR-020). Reads that arrive while an ask is under way
//! share the next one, so a burst of reads costs one round trip.

mod apply;
mod coalesce;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use futures_util::future::{Either, select};
use openraft::type_config::alias::WatchReceiverOf;
use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::{LinearizerOption, Raft, RaftMetrics, ReadPolicy};
use tokio::sync::mpsc;
use tokio::time::Instant as TokioInstant;

pub(super) use coalesce::ReadIndexCoalescer;

use super::Config;
use super::machine::Bridge;
use super::peer::{Link, read_index};
use super::transport::Transport;
use super::wire::{self, Recipient};
use apply::{PendingApply, RaftApplied, release};
use coalesce::{RoundOutcome, RoundRx};

/// The read option for both the leader's own reads and its answers to a
/// replica's `Request::ReadIndex`: the leader confirms with a quorum that it
/// still leads (`ReadPolicy::ReadIndex`). A lease read would skip that round
/// but rests on bounded clock drift and on the leader seeing its own pauses.
pub(super) fn read_option() -> LinearizerOption {
    LinearizerOption::from(ReadPolicy::ReadIndex)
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
/// Cap on how many waiting reads Stage 1 drains in a single batch so completed
/// rounds cannot be starved under continuous read load.
const MAX_DRAIN_BATCH: usize = 1_024;

/// Called once with whether the member may answer the read now.
pub type Current = Box<dyn FnOnce(bool) + Send>;

/// Hands reads to a member's reader; clones share it.
#[derive(Clone)]
pub struct Reader {
    reads: mpsc::UnboundedSender<Current>,
    metrics: WatchReceiverOf<Config, RaftMetrics<Config>>,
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

    /// The last entry this member applied; 0 before the first.
    #[must_use]
    pub fn applied(&self) -> u64 {
        let applied = self.metrics.borrow_watched().last_applied;
        applied.map_or(0, |log_id| log_id.index)
    }
}

/// Where a member's reads ask: its Raft, shared leader `ReadIndex` coalescer,
/// every member's Raft address, its own id, the frame limit and the
/// transport its links use.
pub(super) struct Asking<T> {
    pub(super) raft: Raft<Config, Bridge>,
    pub(super) read_index: ReadIndexCoalescer,
    pub(super) peers: BTreeMap<u64, String>,
    pub(super) own: u64,
    pub(super) limit: u32,
    pub(super) transport: T,
}

/// The reader and the loop to run on the group's runtime.
pub(super) fn start<T: Transport>(
    asking: Asking<T>,
) -> (Reader, impl Future<Output = ()> + Send + 'static) {
    let (reads, waiting) = mpsc::unbounded_channel();
    let metrics = asking.raft.metrics();
    (Reader { reads, metrics }, run(asking, waiting))
}

type LeaderWait = Pin<Box<dyn Future<Output = Option<RoundOutcome>> + Send>>;

struct LeaderRound {
    round_id: u64,
    wait: LeaderWait,
    batch: Vec<Current>,
}

enum Stage1Event {
    LeaderDone(Option<RoundOutcome>, Vec<Current>),
    Arrived(Vec<Current>),
    Closed,
}

fn box_round_wait(mut rx: RoundRx) -> LeaderWait {
    Box::pin(async move {
        rx.wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|outcome| outcome.as_ref().cloned())
    })
}

async fn next_stage1_event(
    pending: &mut VecDeque<LeaderRound>,
    waiting: &mut mpsc::UnboundedReceiver<Current>,
) -> Stage1Event {
    std::future::poll_fn(|cx| {
        if let Some(front) = pending.front_mut()
            && let Poll::Ready(outcome) = front.wait.as_mut().poll(cx)
            && let Some(done) = pending.pop_front()
        {
            return Poll::Ready(Stage1Event::LeaderDone(outcome, done.batch));
        }
        match waiting.poll_recv(cx) {
            Poll::Ready(Some(first)) => {
                let mut batch = vec![first];
                for _ in 1..MAX_DRAIN_BATCH {
                    match waiting.try_recv() {
                        Ok(next) => batch.push(next),
                        Err(_) => break,
                    }
                }
                Poll::Ready(Stage1Event::Arrived(batch))
            }
            Poll::Ready(None) if pending.is_empty() => Poll::Ready(Stage1Event::Closed),
            Poll::Ready(None) | Poll::Pending => Poll::Pending,
        }
    })
    .await
}

fn dispatch_apply(
    metrics: &WatchReceiverOf<Config, RaftMetrics<Config>>,
    apply_tx: &mpsc::UnboundedSender<PendingApply>,
    index: u64,
    batch: Vec<Current>,
) {
    let already_applied = metrics
        .borrow_watched()
        .last_applied
        .is_some_and(|id| id.index >= index);
    if already_applied {
        release(batch, true);
        return;
    }
    let deadline = TokioInstant::now()
        .checked_add(APPLY)
        .unwrap_or_else(TokioInstant::now);
    if let Err(returned) = apply_tx.send(PendingApply {
        index,
        deadline,
        batch,
    }) {
        release(returned.0.batch, false);
    }
}

async fn run<T: Transport>(asking: Asking<T>, waiting: mpsc::UnboundedReceiver<Current>) {
    let apply_metrics = asking.raft.metrics();
    let (apply_tx, apply_rx) = mpsc::unbounded_channel();
    futures_util::future::join(
        stage1(asking, waiting, apply_tx),
        apply::run(RaftApplied(apply_metrics), apply_rx),
    )
    .await;
}

async fn stage1<T: Transport>(
    asking: Asking<T>,
    mut waiting: mpsc::UnboundedReceiver<Current>,
    apply_tx: mpsc::UnboundedSender<PendingApply>,
) {
    let group = wire::group_id(&asking.peers);
    let metrics = asking.raft.metrics();
    let mut links: BTreeMap<u64, Link<T>> = BTreeMap::new();
    let mut pending_leader: VecDeque<LeaderRound> = VecDeque::new();
    loop {
        match next_stage1_event(&mut pending_leader, &mut waiting).await {
            Stage1Event::Closed => return,
            Stage1Event::LeaderDone(Some(Ok(index)), batch) => {
                dispatch_apply(&metrics, &apply_tx, index, batch);
            }
            Stage1Event::LeaderDone(_, batch) => {
                ask_and_dispatch(&asking, group, &mut links, &metrics, &apply_tx, batch).await;
            }
            Stage1Event::Arrived(mut batch) => {
                if metrics.borrow_watched().current_leader == Some(asking.own) {
                    enqueue_leader_batch(&asking.read_index, &mut pending_leader, batch);
                    continue;
                }
                // Stepped down while earlier rounds were queued: combine them
                // into the follower retry started strictly after both arrived.
                let mut combined = Vec::new();
                while let Some(stale) = pending_leader.pop_front() {
                    combined.extend(stale.batch);
                }
                combined.append(&mut batch);
                ask_and_dispatch(&asking, group, &mut links, &metrics, &apply_tx, combined).await;
            }
        }
    }
}

fn enqueue_leader_batch(
    read_index: &ReadIndexCoalescer,
    pending: &mut VecDeque<LeaderRound>,
    batch: Vec<Current>,
) {
    let (round_id, rx) = read_index.join();
    if let Some(back) = pending.back_mut()
        && back.round_id == round_id
    {
        back.batch.extend(batch);
        return;
    }
    pending.push_back(LeaderRound {
        round_id,
        wait: box_round_wait(rx),
        batch,
    });
}

async fn ask_and_dispatch<T: Transport>(
    asking: &Asking<T>,
    group: u64,
    links: &mut BTreeMap<u64, Link<T>>,
    metrics: &WatchReceiverOf<Config, RaftMetrics<Config>>,
    apply_tx: &mpsc::UnboundedSender<PendingApply>,
    batch: Vec<Current>,
) {
    match read_point(asking, group, links).await {
        Some(index) => dispatch_apply(metrics, apply_tx, index, batch),
        None => release(batch, false),
    }
}

/// The leader's read index: asked again while no leader is known, or the
/// one asked does not answer or no longer leads, for up to [`LEADER`].
async fn read_point<T: Transport>(
    asking: &Asking<T>,
    group: u64,
    links: &mut BTreeMap<u64, Link<T>>,
) -> Option<u64> {
    let until = TokioInstant::now().checked_add(LEADER)?;
    loop {
        let left = until.saturating_duration_since(TokioInstant::now());
        if let Some(index) = ask(asking, (group, left), links).await {
            return Some(index);
        }
        if TokioInstant::now() >= until {
            return None;
        }
        tokio::time::sleep(AGAIN).await;
    }
}

/// Resolves once `metrics` reports a leader other than `expected` (or closes).
async fn leader_changed(metrics: &mut WatchReceiverOf<Config, RaftMetrics<Config>>, expected: u64) {
    loop {
        if metrics.borrow_watched().current_leader != Some(expected) {
            return;
        }
        if metrics.changed().await.is_err() {
            return;
        }
    }
}

/// Asks `link` for `leader`'s read index within `wait`, aborting early if this
/// member learns that `leader` no longer leads.
async fn read_index_until_moved<T: Transport>(
    link: &mut Link<T>,
    wait: Duration,
    metrics: &mut WatchReceiverOf<Config, RaftMetrics<Config>>,
    leader: u64,
) -> Option<Result<u64, std::io::Error>> {
    let ask_fut = Box::pin(read_index(link, wait));
    let moved_fut = Box::pin(leader_changed(metrics, leader));
    match select(ask_fut, moved_fut).await {
        Either::Left((result, _)) => Some(result),
        Either::Right(((), _)) => None,
    }
}

/// The read index of the leader this member knows within `left`: asked
/// over a link kept per leader, or this member's own when it leads. A kept
/// connection is dead once the leader's process restarted, and an exchange
/// that fails drops it, so a failure on one is asked again over a new one.
async fn ask<T: Transport>(
    asking: &Asking<T>,
    (group, left): (u64, Duration),
    links: &mut BTreeMap<u64, Link<T>>,
) -> Option<u64> {
    let mut metrics = asking.raft.metrics();
    let known = metrics.borrow_watched().current_leader;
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
        return asking.read_index.read_index().await.ok();
    }
    let address = asking.peers.get(&leader)?;
    let link = links.entry(leader).or_insert_with(|| {
        let recipient = Recipient {
            group,
            member: leader,
        };
        Link::to(
            asking.transport.clone(),
            address.clone(),
            recipient,
            asking.limit,
        )
    });
    let kept = link.connected();
    let wait = ASK.min(left.max(AGAIN));
    match read_index_until_moved(link, wait, &mut metrics, leader).await? {
        Ok(index) => Some(index),
        Err(_) if kept && metrics.borrow_watched().current_leader == Some(leader) => {
            read_index_until_moved(link, wait, &mut metrics, leader)
                .await?
                .ok()
        }
        Err(_) => None,
    }
}
