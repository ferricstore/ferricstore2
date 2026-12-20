//! What a member owes its group while it leads (ADR-020, ADR-034): every
//! listed member in the membership, and leadership handed to the most
//! up-to-date voter once it leads without voting or is stopping.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use openraft::Raft;
use openraft::storage::RaftStateMachine;
use openraft::type_config::async_runtime::watch::WatchReceiver;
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

/// What a leader still owes its group: the listed members missing from
/// the membership, and the voter to hand leadership to when it leads
/// without voting or is `stopping` (ADR-034). `OpenRaft` steps down only a leader removed from the
/// membership; one demoted, and so kept as a learner, would lead on, so it
/// hands leadership to the most up-to-date voter once its demotion is
/// committed and so is every entry it appended (its machine stopped taking
/// writes when it was demoted, so a round it decided is not lost). Nothing
/// while member `own` does not lead.
fn owed<SM>(
    raft: &Raft<Config, SM>,
    listed: &BTreeSet<u64>,
    (own, stopping): (u64, bool),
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
    let missing = listed
        .iter()
        .copied()
        .filter(|member| membership.get_node(member).is_none())
        .collect();
    let committed = metrics.committed_membership_config == metrics.membership_config
        && metrics.cluster_committed.map(|log_id| log_id.index) == metrics.last_log_index;
    let hand_to = if committed && (stopping || held(&metrics, own) != Some(Role::Voter)) {
        let matched = |voter: &u64| {
            metrics
                .replication
                .as_ref()
                .and_then(|replication| replication.get(voter).copied().flatten())
        };
        membership
            .voter_ids()
            .filter(|voter| *voter != own)
            .max_by_key(matched)
    } else {
        None
    };
    (missing, hand_to)
}

/// While member `own` leads, adds every member of `listed` missing from
/// the membership as a learner (one that started late, or one a leader
/// elected before it added it left out: the voters formed the group, so a
/// missing member is a replica), and hands leadership on when it leads
/// without voting or once it is `stopping` ([`owed`]). Looks every
/// [`LOOK_EVERY`], every [`LOOK_STOPPING`] once stopping; returns once
/// `raft` stops.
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
    // When this member last handed leadership on, so the hand-off is not
    // asked again on every look while it is under way.
    let mut handed: Option<Instant> = None;
    loop {
        let stops = stopping.load(Ordering::Acquire);
        tokio::time::sleep(if stops { LOOK_STOPPING } else { LOOK_EVERY }).await;
        if raft.metrics().borrow_watched().running_state.is_err() {
            return;
        }
        let (missing, hand_to) = owed(&raft, &listed, (own, stops));
        for member in missing {
            // Refused while a change is still being committed, or before
            // this leader committed an entry of its own term: looked at
            // again.
            let _added = raft.add_learner(member, (), false).await;
        }
        settled = hand_to.and(settled.or_else(|| Some(Instant::now())));
        let due = settled.is_some_and(|at| at.elapsed() >= SETTLED)
            && handed.is_none_or(|at| at.elapsed() >= HAND_AGAIN);
        if let Some(to) = hand_to.filter(|_| due) {
            handed = Some(Instant::now());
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
