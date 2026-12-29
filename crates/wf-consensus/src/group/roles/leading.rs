//! What a member owes its group while it leads (ADR-020, ADR-034): every
//! listed member in the membership, and leadership handed to the most
//! up-to-date voter once it leads without voting or is stopping, or its disk
//! stays short while another's is not (ADR-060).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use openraft::storage::RaftStateMachine;
use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::{Instant as _, Raft, RaftMetrics};
use tokio::time::Instant;
use wf_ports::consensus::log::ReplicatedMachine;

use super::super::Config;
use super::super::supplies::Supplies;
use super::{Role, held};

#[cfg(test)]
mod tests;

/// How often a member looks at what it owes its group as a leader. A
/// timer rather than every change of its metrics, which change with every
/// append.
const LOOK_EVERY: Duration = Duration::from_millis(200);

/// How often a stopping member looks, so it hands leadership on soon
/// after its last round is committed (ADR-034).
const LOOK_STOPPING: Duration = Duration::from_millis(20);

/// How long a leader waits for a hand-off it asked for before it asks
/// again.
const HAND_AGAIN: Duration = Duration::from_millis(500);

/// How long a leader without a vote waits, every entry committed, before it
/// hands leadership on.
const SETTLED: Duration = Duration::from_millis(200);

/// A voter whose last heartbeat or replication acknowledgment is within this
/// window is preferred ahead of silent peers during leadership handover.
const RECENT_HEARTBEAT: Duration = Duration::from_secs(1);

/// Whether `voter` holds all that is committed, as the member that leads
/// knows from `metrics`.
pub(in super::super) fn holds_all(metrics: &RaftMetrics<Config>, voter: u64) -> bool {
    let matched = metrics.replication.as_ref().and_then(|of| of.get(&voter));
    matched.copied().flatten() >= metrics.cluster_committed
}

/// When a leader that is to hand leadership on does.
#[derive(Default)]
struct HandingOn {
    /// The term it led in when it last looked.
    term: u64,
    /// Since when every entry was committed in that term while it was to go:
    /// a round its shards decided before they stopped taking writes may
    /// still be on its way to the log, so it hands leadership on only once
    /// nothing was appended for [`SETTLED`].
    settled: Option<Instant>,
    /// When this member last handed leadership on, and which voter it asked,
    /// so each retry rotates past an unresponsive voter.
    handed: Option<Instant>,
    last_tried: Option<u64>,
}

impl HandingOn {
    /// The voter to hand leadership to now, when it is to go `to` one in
    /// `term`.
    fn now(&mut self, term: u64, to: Option<u64>) -> Option<u64> {
        if self.term != term {
            // Elected again, it may have taken requests in between.
            (self.term, self.settled) = (term, None);
        }
        if to.is_none() {
            self.last_tried = None;
        }
        self.settled = to.and(self.settled.or_else(|| Some(Instant::now())));
        let due = self.settled.is_some_and(|at| at.elapsed() >= SETTLED)
            && self.handed.is_none_or(|at| at.elapsed() >= HAND_AGAIN);
        let to = to.filter(|_| due)?;
        (self.handed, self.last_tried) = (Some(Instant::now()), Some(to));
        Some(to)
    }
}

/// Chooses the best voter other than `own` to hand leadership to, preferring
/// voters with a recent heartbeat, then those that have `room` and lack nothing
/// that is committed, rotating past `last_tried` across retry cycles, and
/// breaking ties by highest matched log id.
fn pick_handover(
    metrics: &RaftMetrics<Config>,
    own: u64,
    last_tried: Option<u64>,
    room: impl Fn(u64) -> bool,
) -> Option<u64> {
    let rank = |voter: &u64| {
        let responsive = metrics
            .heartbeat
            .as_ref()
            .and_then(|heartbeats| heartbeats.get(voter).and_then(Option::as_ref))
            .is_some_and(|at| at.elapsed() < RECENT_HEARTBEAT);
        let leads_on = room(*voter) && holds_all(metrics, *voter);
        let not_last = last_tried != Some(*voter);
        let matched = metrics
            .replication
            .as_ref()
            .and_then(|replication| replication.get(voter).copied().flatten());
        (responsive, leads_on, not_last, matched)
    };
    metrics
        .membership_config
        .membership()
        .voter_ids()
        .filter(|voter| *voter != own)
        .max_by_key(rank)
}

/// What a leader still owes its group: the listed members missing from
/// the membership (empty while `stopping`), and the voter to hand leadership
/// to when it leads without voting, is `stopping` (ADR-034) or `yields` to
/// one with more room (ADR-060). `OpenRaft`
/// steps down only a leader removed from the membership; one demoted, and so
/// kept as a learner, would lead on, so it hands leadership to the most
/// up-to-date responsive voter once its demotion is committed and so is every
/// entry it appended (its machine stopped taking writes when it was demoted,
/// so a round it decided is not lost). Nothing while member `own` does not
/// lead.
fn owed<SM>(
    raft: &Raft<Config, SM>,
    listed: &BTreeSet<u64>,
    (own, stopping, yields): (u64, bool, bool),
    last_tried: Option<u64>,
    supplies: &Supplies,
) -> (Vec<u64>, Option<u64>)
where
    SM: RaftStateMachine<Config>,
{
    let metrics = raft.metrics();
    let metrics = metrics.borrow_watched();
    if metrics.current_leader != Some(own) {
        return (Vec::new(), None);
    }
    let membership = metrics.membership_config.membership();
    let missing = if stopping {
        Vec::new()
    } else {
        listed
            .iter()
            .copied()
            .filter(|member| membership.get_node(member).is_none())
            .collect()
    };
    let committed = metrics.committed_membership_config == metrics.membership_config
        && metrics.cluster_committed.map(|log_id| log_id.index) == metrics.last_log_index;
    let goes = stopping || yields || held(&metrics, own) != Some(Role::Voter);
    let hand_to = (committed && goes)
        .then(|| pick_handover(&metrics, own, last_tried, |voter| supplies.has_room(voter)))
        .flatten();
    (missing, hand_to)
}

/// The term in which a leader whose disk stays short stopped taking requests:
/// what it decided until then is still to be committed, as when it is demoted
/// (ADR-020), and it takes none before it was elected again.
#[derive(Default)]
struct Yielding(Option<u64>);

impl Yielding {
    /// Whether member `own` hands leadership on for its disk, as `supplies`
    /// says; its `machine` takes no more requests from when it first does.
    fn now<SM>(
        &mut self,
        raft: &Raft<Config, SM>,
        own: u64,
        (supplies, machine): (&Supplies, &dyn ReplicatedMachine),
    ) -> bool
    where
        SM: RaftStateMachine<Config>,
    {
        let metrics = raft.metrics();
        let (leader, term) = {
            let metrics = metrics.borrow_watched();
            (metrics.current_leader, metrics.current_term)
        };
        if leader != Some(own) {
            return false;
        }
        if self.0 != Some(term) && supplies.yields(term) {
            tracing::warn!(
                "member {own}: hands leadership on: its disk stays short, and another \
                 member's is not"
            );
            self.0 = Some(term);
            machine.demote();
        }
        self.0 == Some(term)
    }
}

/// While member `own` leads, adds every member of `listed` missing from
/// the membership as a learner (skipped once `stopping`), and hands
/// leadership on when it leads without voting, once it is `stopping`, or
/// when its disk stays short, as `supplies` says ([`owed`]). Looks every [`LOOK_EVERY`], every [`LOOK_STOPPING`] once
/// stopping; returns once `raft` stops.
pub(in super::super) async fn keep<SM>(
    raft: Raft<Config, SM>,
    listed: BTreeSet<u64>,
    (own, stopping): (u64, Arc<AtomicBool>),
    (supplies, machine): (Arc<Supplies>, Arc<dyn ReplicatedMachine>),
) where
    SM: RaftStateMachine<Config>,
{
    let mut handing = HandingOn::default();
    let mut yielding = Yielding::default();
    loop {
        let stops = stopping.load(Ordering::Acquire);
        tokio::time::sleep(if stops { LOOK_STOPPING } else { LOOK_EVERY }).await;
        let term = {
            let metrics = raft.metrics();
            let metrics = metrics.borrow_watched();
            if metrics.running_state.is_err() {
                return;
            }
            metrics.current_term
        };
        let yields = yielding.now(&raft, own, (&supplies, &*machine));
        let goes = (own, stops, yields);
        let (missing, hand_to) = owed(&raft, &listed, goes, handing.last_tried, &supplies);
        if !stops {
            for member in missing {
                // Refused while a change is still being committed, or before
                // this leader committed an entry of its own term: looked at
                // again.
                let _added = raft.add_learner(member, (), false).await;
            }
        }
        if let Some(to) = handing.now(term, hand_to)
            && raft.trigger().transfer_leader(to).await.is_err()
        {
            return;
        }
    }
}

/// The member that leads once one other than `own` does, within `wait` of
/// the runtime's clock; `None` when none did.
pub(in super::super) async fn handed<SM>(
    raft: &Raft<Config, SM>,
    own: u64,
    wait: Duration,
) -> Option<u64>
where
    SM: RaftStateMachine<Config>,
{
    let until = Instant::now().checked_add(wait)?;
    loop {
        let leader = raft.metrics().borrow_watched().current_leader;
        if leader.is_some_and(|leader| leader != own) {
            return leader;
        }
        if Instant::now() >= until {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
