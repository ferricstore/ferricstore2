//! What a member owes its group while it leads (ADR-020, ADR-034): every
//! listed member in the membership, and leadership handed to the most
//! up-to-date voter once it leads without voting or is stopping.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use openraft::storage::RaftStateMachine;
use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::{Instant as _, Raft, RaftMetrics};
use tokio::time::Instant;

use super::super::Config;
use super::{Role, held};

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

/// Chooses the best voter other than `own` to hand leadership to, preferring
/// voters with a recent heartbeat, rotating past `last_tried` across retry
/// cycles, and breaking ties by highest matched log id.
fn pick_handover(metrics: &RaftMetrics<Config>, own: u64, last_tried: Option<u64>) -> Option<u64> {
    let rank = |voter: &u64| {
        let responsive = metrics
            .heartbeat
            .as_ref()
            .and_then(|heartbeats| heartbeats.get(voter).and_then(Option::as_ref))
            .is_some_and(|at| at.elapsed() < RECENT_HEARTBEAT);
        let not_last = last_tried != Some(*voter);
        let matched = metrics
            .replication
            .as_ref()
            .and_then(|replication| replication.get(voter).copied().flatten());
        (responsive, not_last, matched)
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
/// to when it leads without voting or is `stopping` (ADR-034). `OpenRaft`
/// steps down only a leader removed from the membership; one demoted, and so
/// kept as a learner, would lead on, so it hands leadership to the most
/// up-to-date responsive voter once its demotion is committed and so is every
/// entry it appended (its machine stopped taking writes when it was demoted,
/// so a round it decided is not lost). Nothing while member `own` does not
/// lead.
fn owed<SM>(
    raft: &Raft<Config, SM>,
    listed: &BTreeSet<u64>,
    (own, stopping): (u64, bool),
    last_tried: Option<u64>,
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
    let hand_to = if committed && (stopping || held(&metrics, own) != Some(Role::Voter)) {
        pick_handover(&metrics, own, last_tried)
    } else {
        None
    };
    (missing, hand_to)
}

/// While member `own` leads, adds every member of `listed` missing from
/// the membership as a learner (skipped once `stopping`), and hands
/// leadership on when it leads without voting or once it is `stopping`
/// ([`owed`]). Looks every [`LOOK_EVERY`], every [`LOOK_STOPPING`] once
/// stopping; returns once `raft` stops.
pub(in super::super) async fn keep<SM>(
    raft: Raft<Config, SM>,
    listed: BTreeSet<u64>,
    (own, stopping): (u64, Arc<AtomicBool>),
) where
    SM: RaftStateMachine<Config>,
{
    // Since when every entry was committed while this member led without
    // voting: a round its shards decided before they stopped taking writes
    // may still be on its way to the log, so it hands leadership on only
    // once nothing was appended for [`SETTLED`].
    let mut settled: Option<Instant> = None;
    // When this member last handed leadership on, and which voter it asked,
    // so each retry rotates past an unresponsive voter.
    let mut handed: Option<Instant> = None;
    let mut last_tried: Option<u64> = None;
    loop {
        let stops = stopping.load(Ordering::Acquire);
        tokio::time::sleep(if stops { LOOK_STOPPING } else { LOOK_EVERY }).await;
        if raft.metrics().borrow_watched().running_state.is_err() {
            return;
        }
        let (missing, hand_to) = owed(&raft, &listed, (own, stops), last_tried);
        if !stops {
            for member in missing {
                // Refused while a change is still being committed, or before
                // this leader committed an entry of its own term: looked at
                // again.
                let _added = raft.add_learner(member, (), false).await;
            }
        }
        if hand_to.is_none() {
            last_tried = None;
        }
        settled = hand_to.and(settled.or_else(|| Some(Instant::now())));
        let due = settled.is_some_and(|at| at.elapsed() >= SETTLED)
            && handed.is_none_or(|at| at.elapsed() >= HAND_AGAIN);
        if let Some(to) = hand_to.filter(|_| due) {
            handed = Some(Instant::now());
            last_tried = Some(to);
            if raft.trigger().transfer_leader(to).await.is_err() {
                return;
            }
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

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;
    use std::time::Duration;

    use openraft::impls::leader_id_adv::LeaderId;
    use openraft::{Instant as _, LogId, Membership, RaftMetrics, StoredMembership};

    use super::{Config, pick_handover};

    type Moment = openraft::type_config::alias::InstantOf<Config>;

    fn log_id(index: u64) -> LogId<LeaderId<u64, u64>> {
        LogId::new(
            LeaderId {
                term: 1,
                node_id: 1,
            },
            index,
        )
    }

    fn metrics_with(
        voters: &[u64],
        matched: &[(u64, u64)],
        heartbeats: &[(u64, Duration)],
    ) -> RaftMetrics<Config> {
        let mut metrics = RaftMetrics::new_initial(1);
        let ids: BTreeSet<u64> = voters.iter().copied().collect();
        metrics.membership_config = Arc::new(StoredMembership::new(
            None,
            Membership::new_with_defaults(vec![ids], []),
        ));
        metrics.replication = Some(
            matched
                .iter()
                .map(|&(id, idx)| (id, Some(log_id(idx))))
                .collect::<BTreeMap<_, _>>(),
        );
        let now = Moment::now();
        metrics.heartbeat = Some(
            heartbeats
                .iter()
                .map(|&(id, ago)| (id, now.checked_sub(ago).map(Into::into)))
                .collect::<BTreeMap<_, _>>(),
        );
        metrics
    }

    #[test]
    fn pick_handover_prefers_responsive_voter_and_rotates_past_last_tried() {
        // Voter 2 has higher matched index but its heartbeat is stale (5s ago);
        // voter 3 has a recent heartbeat (10ms ago) and is chosen immediately.
        let stale = metrics_with(
            &[1, 2, 3],
            &[(2, 100), (3, 90)],
            &[(2, Duration::from_secs(5)), (3, Duration::from_millis(10))],
        );
        assert_eq!(pick_handover(&stale, 1, None), Some(3));

        // When both voters appear recently responsive (e.g. voter 2 just froze),
        // the first cycle picks higher-matched voter 2, and the next rotates to 3.
        let fresh = metrics_with(
            &[1, 2, 3],
            &[(2, 100), (3, 95)],
            &[
                (2, Duration::from_millis(10)),
                (3, Duration::from_millis(10)),
            ],
        );
        assert_eq!(pick_handover(&fresh, 1, None), Some(2));
        assert_eq!(pick_handover(&fresh, 1, Some(2)), Some(3));
        assert_eq!(pick_handover(&fresh, 1, Some(3)), Some(2));

        // With only one other voter, rotation still selects that voter.
        let pair = metrics_with(&[1, 2], &[(2, 50)], &[(2, Duration::from_millis(10))]);
        assert_eq!(pick_handover(&pair, 1, Some(2)), Some(2));
    }
}
