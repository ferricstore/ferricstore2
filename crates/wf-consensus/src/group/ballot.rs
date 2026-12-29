//! Whether this member may vote and stand for election, and which leaders'
//! entries it may take (ADR-019, ADR-042).
//!
//! Raft's safety rests on a voter keeping its log and its vote. A member
//! whose log lacks the mark that it votes (saved once it may) may have lost
//! its storage, or stopped while catching up after losing it, and its vote
//! could then elect a member that lacks entries only it and a stopped
//! member held: those entries would be lost. It could elect the member
//! itself, which asks nobody for its own vote, so until it votes it does not
//! stand for election either (ADR-061). So such a member first asks
//! every other member what it holds. If none holds a log beyond a forming
//! group's first entry, the group is new and it votes. Otherwise it votes
//! once it applied a commit point that a leader at least as new as every
//! other member's vote set in its own term: such a leader holds every entry
//! committed before it, so the member then holds every entry its lost log
//! had taken.
//!
//! Its acknowledgments count toward a commit as its vote counts toward an
//! election, and with its log it lost its vote, which kept it from taking
//! an older leader's entries. So until it votes it takes no entries before
//! every other member answered, and then only from a leader at least as new
//! as the newest vote they hold, which its lost vote was no newer than
//! (ADR-042). A member that starts with data in the place of its group's
//! first entry (ADR-052) takes no entries that follow another first entry:
//! they are of a group formed without the data, and `OpenRaft`, which holds
//! that entry for committed, would apply them on top. Leaders are compared as `OpenRaft`'s `leader_id_adv` compares
//! them, by term and then by member.

#[cfg(test)]
mod tests;

use std::sync::{Mutex, PoisonError};

use openraft::raft::AppendEntriesRequest;
use openraft::type_config::alias::{LogIdOf, VoteOf};

use super::Config;
use super::wire::Leader;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Standing {
    /// It votes.
    Votes,
    /// It started without the mark and has not heard from every other
    /// member.
    Asking,
    /// The group exists and this member lost its log: it takes entries from
    /// leaders at least as new as `newest`, the newest vote another member
    /// holds, and waits to apply a commit point one of them set.
    CatchingUp { newest: Leader },
}

#[derive(Debug)]
struct State {
    standing: Standing,
    /// The first commit point taken from the newest leader that committed
    /// an entry of its own term: (that leader, the point's index).
    point: Option<(Leader, u64)>,
    /// The first entry, when this member holds data in its place.
    first: Option<LogIdOf<Config>>,
    /// Whether it said that another group's leader reaches it.
    told: bool,
}

/// The answer to an append or a snapshot from a leader this member may not
/// take while it catches up (ADR-042): the leader counts it unreachable.
const NOT_TAKING: &str = "member catching up: not from this leader";

/// The answer to entries that follow another first entry than the data this
/// member started with (ADR-052).
const ANOTHER_GROUP: &str = "member holds another group's data";

/// This member's standing, shared by its peer server and its join task.
pub(super) struct Ballot(Mutex<State>);

impl Ballot {
    /// A member whose log has the mark votes; one without (`fresh`) asks
    /// first.
    pub(super) const fn new(fresh: bool) -> Self {
        Self(Mutex::new(State {
            standing: if fresh {
                Standing::Asking
            } else {
                Standing::Votes
            },
            point: None,
            first: None,
            told: false,
        }))
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        // The state is plain values: a panic elsewhere cannot leave it half
        // written.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether this member may vote now.
    pub(super) fn votes(&self) -> bool {
        self.state().standing == Standing::Votes
    }

    /// No other member holds a log: the group is new.
    pub(super) fn open(&self) {
        self.state().standing = Standing::Votes;
    }

    /// Another member holds a log, so this member lost its own; `newest` is
    /// the newest vote the other members hold.
    pub(super) fn catch_up(&self, newest: Leader) {
        self.state().standing = Standing::CatchingUp { newest };
    }

    /// Whether this member takes a snapshot from the leader of `vote`, or the
    /// answer that it does not. One that votes takes any: its Raft decides, on
    /// its own vote.
    pub(super) fn admits(&self, vote: &VoteOf<Config>) -> Result<(), &'static str> {
        if admitted(self.state().standing, Leader::of(vote)) {
            Ok(())
        } else {
            Err(NOT_TAKING)
        }
    }

    /// This member holds, or is being sent, data that stands for the entries
    /// up to `position`: where that is the first entry, only entries after
    /// that very one follow it, from now on.
    pub(super) fn starts(&self, position: LogIdOf<Config>) {
        if position.index == 0 {
            self.state().first = Some(position);
        }
    }

    /// Whether this member takes `append`, or the answer that it does not; if
    /// it does, notes the commit point of a leader that committed an entry of
    /// its own term. A later leader's point replaces an earlier one; under one
    /// leader the first stays, so writes do not move it.
    pub(super) fn take(&self, append: &AppendEntriesRequest<Config>) -> Result<(), &'static str> {
        let mut state = self.state();
        let leader = Leader::of(&append.vote);
        if !admitted(state.standing, leader) {
            return Err(NOT_TAKING);
        }
        if let Some(first) = &state.first
            && follows_another(first, append)
        {
            if !std::mem::replace(&mut state.told, true) {
                tracing::error!(
                    "member {} leads a group formed without this member's data, which this member \
                     keeps: stop the other members, empty their data directories and start them \
                     again",
                    leader.member
                );
            }
            return Err(ANOTHER_GROUP);
        }
        if state.standing != Standing::Votes
            && let Some(commit) = &append.leader_commit
            && commit.committed_leader_id() == &append.vote.leader_id
            && state.point.is_none_or(|(earlier, _)| leader > earlier)
        {
            state.point = Some((leader, commit.index));
        }
        Ok(())
    }

    /// Whether this member votes, now that it applied up to `applied`.
    pub(super) fn applied(&self, applied: Option<u64>) -> bool {
        let mut state = self.state();
        if let Standing::CatchingUp { newest } = state.standing
            && let Some((leader, point)) = state.point
            && leader >= newest
            && applied.is_some_and(|applied| applied >= point)
        {
            state.standing = Standing::Votes;
        }
        state.standing == Standing::Votes
    }
}

/// Whether the entries of `append` follow another first entry than `first`:
/// it is named as the one before them, or is the first of them.
fn follows_another(first: &LogIdOf<Config>, append: &AppendEntriesRequest<Config>) -> bool {
    let named = append
        .prev_log_id
        .as_ref()
        .or_else(|| append.entries.first().map(|entry| &entry.log_id));
    named.is_some_and(|named| named.index == 0 && named != first)
}

/// Whether a member at `standing` takes entries from `leader`.
fn admitted(standing: Standing, leader: Leader) -> bool {
    match standing {
        Standing::Votes => true,
        Standing::Asking => false,
        Standing::CatchingUp { newest } => leader >= newest,
    }
}
