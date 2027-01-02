//! How a member stands in its group, for the metrics (ADR-051): read from
//! what its Raft publishes, so asking changes and waits for nothing.

use std::time::Duration;

use openraft::Instant as _;
use openraft::type_config::async_runtime::watch::WatchReceiver;
use wf_ports::consensus::reserves::Left;

use super::super::roles::Role;
use super::super::transport::Transport;
use super::Member;

/// How a member stands in its group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    /// Whether it leads.
    pub leads: bool,
    /// The member that leads, as it knows it.
    pub leader: Option<u64>,
    /// Whether it votes, as its group's last membership and the mark in its
    /// own log say: one that lost its data does not before it caught up
    /// (ADR-019), so the group has one vote less until then.
    pub votes: bool,
    /// The term it knows.
    pub term: u64,
    /// The last entry in its log.
    pub last_log: Option<u64>,
    /// The last entry it applied.
    pub applied: Option<u64>,
    /// The last entry its newest snapshot holds.
    pub snapshot: Option<u64>,
    /// The others, as the leader sees them; empty on one that does not lead.
    pub others: Vec<Other>,
}

/// Another member, as the leader sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Other {
    /// Its id.
    pub member: u64,
    /// Entries of the leader's log it is not known to hold.
    pub behind: u64,
    /// How long since it last answered this leader; `None` when it has not
    /// answered it yet.
    pub silent: Option<Duration>,
    /// What it has left of its memory and disk, when it said so in the last
    /// two seconds (ADR-060).
    pub left: Option<Left>,
}

/// How many entries a log whose last one is `last` has.
fn entries(last: Option<u64>) -> u64 {
    last.map_or(0, |last| last.saturating_add(1))
}

impl<T: Transport> Member<T> {
    /// How this member stands in its group.
    #[must_use]
    pub fn status(&self) -> Status {
        let votes = self.role() == Role::Voter && self.stores.0.voter();
        let metrics = self.raft.metrics();
        let seen = metrics.borrow_watched();
        let leads = seen.running_state.is_ok() && seen.current_leader == Some(self.id);
        let answered = |member: &u64| {
            let at = seen.heartbeat.as_ref()?.get(member)?.as_ref()?;
            Some(at.elapsed())
        };
        let lately = self.supplies.lately();
        let others = seen
            .replication
            .iter()
            .flatten()
            .filter(|(member, _)| leads && **member != self.id)
            .map(|(member, held)| Other {
                member: *member,
                behind: entries(seen.last_log_index)
                    .saturating_sub(entries(held.as_ref().map(|held| held.index))),
                silent: answered(member),
                left: lately.get(member).copied(),
            })
            .collect();
        Status {
            leads,
            leader: seen.current_leader,
            votes,
            term: seen.current_term,
            last_log: seen.last_log_index,
            applied: seen.last_applied.as_ref().map(|applied| applied.index),
            snapshot: seen.snapshot.as_ref().map(|snapshot| snapshot.index),
            others,
        }
    }
}
