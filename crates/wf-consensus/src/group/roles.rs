//! Member roles (ADR-020): voters vote, lead and count toward every
//! quorum; replicas are `OpenRaft` learners, which take and apply every
//! committed entry but never vote. The voters form a group (`join`); its
//! leader then adds every other listed member as a learner, and changes
//! one member's role at a time when asked, which needs no joint
//! configuration; an answer that changes nothing comes only once a quorum
//! confirmed the leader still leads (ADR-043). A leader that is stopping,
//! that no longer votes, or whose disk stays short, hands leadership to the
//! most up-to-date voter (ADR-034, ADR-060, `leading`).

mod leading;
mod voting;

use std::collections::BTreeSet;
use std::time::Duration;

use openraft::error::{ChangeMembershipError, ClientWriteError, LinearizableReadError, RaftError};
use openraft::impls::ChangeMembers;
use openraft::storage::RaftStateMachine;
use openraft::type_config::async_runtime::watch::WatchReceiver;
use openraft::{Raft, RaftMetrics};
use tokio::time::Instant;

use super::Config;
use super::peer::{self, Link};
use super::reads::read_option;
use super::transport::Transport;
use super::wire::{self, Recipient};

pub(super) use leading::{handed, holds_all, keep};
pub(super) use voting::Reach;

/// A member's role in its group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// Votes, may lead and counts toward every quorum.
    Voter,
    /// Takes and applies every committed entry, but never votes.
    Replica,
}

/// The role member `member` holds in the membership `metrics` show, if it
/// is in it.
pub(super) fn held(metrics: &RaftMetrics<Config>, member: u64) -> Option<Role> {
    let membership = metrics.membership_config.membership();
    if membership.voter_ids().any(|voter| voter == member) {
        Some(Role::Voter)
    } else {
        membership.get_node(&member).map(|()| Role::Replica)
    }
}

/// How long a change refused for now (another change still being
/// committed, a new leader that has not committed an entry of its own
/// term, a replica the leader has not added yet) is tried again.
const TRY_FOR: Duration = Duration::from_secs(5);

/// Whether `error` refuses a change only for now.
fn passing(error: &RaftError<Config, ClientWriteError<Config>>) -> bool {
    matches!(
        error.api_error(),
        Some(
            ClientWriteError::LogEntryDiscarded(_)
                | ClientWriteError::ChangeMembershipError(
                    ChangeMembershipError::InProgress(_)
                        | ChangeMembershipError::UncommittedLeaderLog(_)
                        | ChangeMembershipError::LearnerNotFound(_)
                )
        )
    )
}

/// What a membership says of a change: the answer it gives without
/// changing anything, or the edit that makes it.
enum Needed {
    Answer(Result<(), String>),
    /// The edit, and the voters it leaves.
    Edit(ChangeMembers<u64, ()>, BTreeSet<u64>),
}

/// What giving member `member` `role` needs in the membership `metrics`
/// show. A member that already holds the role changes nothing, nor does a
/// replica not added yet (added as one, so nothing to demote); the last
/// voter is never demoted.
fn needed(metrics: &RaftMetrics<Config>, (member, role): (u64, Role)) -> Needed {
    let mut voters: BTreeSet<u64> = metrics.membership_config.membership().voter_ids().collect();
    match (role, held(metrics, member)) {
        (Role::Voter, Some(Role::Voter)) | (Role::Replica, Some(Role::Replica) | None) => {
            Needed::Answer(Ok(()))
        }
        (Role::Replica, Some(Role::Voter)) if voters.len() <= 1 => {
            Needed::Answer(Err("ERR a group needs at least one voter".to_owned()))
        }
        (Role::Replica, Some(Role::Voter)) => {
            voters.remove(&member);
            Needed::Edit(
                ChangeMembers::RemoveVoters(BTreeSet::from([member])),
                voters,
            )
        }
        (Role::Voter, _) => {
            voters.insert(member);
            Needed::Edit(ChangeMembers::AddVoterIds(BTreeSet::from([member])), voters)
        }
    }
}

/// `answer`, which the membership of `raft` gave without changing anything,
/// once it holds (ADR-043): a leader cut off from its group still sees
/// itself leading, in a membership a newer leader may have changed since.
/// So `raft` first confirms with a quorum that it still leads, as a read
/// does, and then answers if the membership it holds is committed and gives
/// the same answer; `None` while it does not (a change under way).
///
/// # Errors
/// [`LEADER_CHANGED`] when `raft` no longer leads, [`NO_QUORUM`] when no
/// quorum confirmed it does, or Raft's own error.
async fn confirmed<SM>(
    raft: &Raft<Config, SM>,
    asked: (u64, Role),
    answer: Result<(), String>,
) -> Result<Option<Result<(), String>>, String>
where
    SM: RaftStateMachine<Config>,
{
    if let Err(error) = raft.ensure_linearizable(read_option()).await {
        return Err(match error.api_error() {
            Some(LinearizableReadError::ForwardToLeader(_)) => LEADER_CHANGED.to_owned(),
            Some(LinearizableReadError::QuorumNotEnough(_)) => NO_QUORUM.to_owned(),
            None => format!("ERR {error}"),
        });
    }
    let metrics = raft.metrics();
    let metrics = metrics.borrow_watched();
    let committed = metrics.committed_membership_config == metrics.membership_config;
    Ok(match needed(&metrics, asked) {
        Needed::Answer(again) if committed && again == answer => Some(answer),
        Needed::Answer(_) | Needed::Edit(..) => None,
    })
}

/// Gives member `member` `role` on `raft`, which leads: a replica becomes
/// a voter, a voter a replica (kept as a learner), as [`needed`]; an
/// answer that changes nothing only once [`confirmed`], a change only while
/// the voters it leaves can carry the group ([`voting`], ADR-053). A change
/// refused for now is tried again for up to [`TRY_FOR`].
///
/// # Errors
/// The reply text of a refusal: the last voter, a member that does not
/// lead or cannot reach a quorum, too few voters left that may vote, or a
/// change still refused for now.
pub(super) async fn change<T: Transport, SM>(
    raft: &Raft<Config, SM>,
    reach: &Reach<'_, T>,
    (member, role): (u64, Role),
) -> Result<(), String>
where
    SM: RaftStateMachine<Config>,
{
    let started = Instant::now();
    loop {
        let wanted = || needed(&raft.metrics().borrow_watched(), (member, role));
        let edit = match wanted() {
            // It leads without a vote: its machine takes nothing more in this
            // term, so it hands leadership on, and whoever leads then makes it
            // a voter again. Made one at once it would stay a leader that
            // takes nothing.
            Needed::Edit(..) if (member, role) == (reach.own.member, Role::Voter) => {
                return Err(LEADER_CHANGED.to_owned());
            }
            Needed::Edit(edit, left) => match voting::carried(raft, reach, &left).await {
                // Asking takes a while, in which another change may be made.
                // The metrics show one from its append on, and Raft refuses
                // this one until that is committed: what they show now is
                // what this one is made on.
                Ok(()) if matches!(wanted(), Needed::Edit(_, now) if now == left) => edit,
                Ok(()) => continue,
                Err(refusal) if refusal == LEADER_CHANGED || started.elapsed() >= TRY_FOR => {
                    return Err(refusal);
                }
                Err(_) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            },
            Needed::Answer(answer) => {
                if let Some(answer) = confirmed(raft, (member, role), answer).await? {
                    return answer;
                }
                if started.elapsed() >= TRY_FOR {
                    return Err("ERR the group's membership is changing; try again".to_owned());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        match raft.change_membership(edit, true).await {
            Ok(_) => return Ok(()),
            Err(error) if passing(&error) && started.elapsed() < TRY_FOR => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(error) if passing(&error) => {
                return Err(format!(
                    "ERR the group's membership is changing; try again ({error})"
                ));
            }
            Err(error)
                if matches!(
                    error.api_error(),
                    Some(ClientWriteError::ForwardToLeader(_))
                ) =>
            {
                return Err(LEADER_CHANGED.to_owned());
            }
            Err(error) => return Err(format!("ERR {error}")),
        }
    }
}

/// How long a member waits for the leader to answer a change it asked:
/// the leader tries it again for up to [`TRY_FOR`].
const ASK_FOR: Duration = Duration::from_secs(10);

/// A member asked for a change it can make only as the leader, and it no
/// longer leads.
const LEADER_CHANGED: &str = "ERR the group's leader changed; try again";

/// A member that sees itself leading could not confirm with a quorum that
/// it still does: one cut off from its group (ADR-043).
const NO_QUORUM: &str = "ERR the group's leader cannot reach a quorum; try again";

/// Whether the leader's `refusal` holds only until leadership settles.
fn for_now(refusal: &str) -> bool {
    refusal == LEADER_CHANGED || refusal == NO_QUORUM
}

/// A change's outcome where it was asked: refused for good, or for now
/// (no leader known, the leader asked no longer leading, cut off or not
/// answering).
enum Asked {
    Refused(String),
    Again(String),
}

/// Asks `leader` of the group `peers` lists for the change.
async fn ask_leader<T: Transport>(
    (peers, limit, transport): (&std::collections::BTreeMap<u64, String>, u32, &T),
    leader: u64,
    (member, role): (u64, Role),
) -> Result<(), Asked> {
    let address = peers
        .get(&leader)
        .ok_or_else(|| Asked::Refused(format!("ERR the leader, member {leader}, is not listed")))?;
    let recipient = Recipient {
        group: wire::group_id(peers),
        member: leader,
    };
    let mut link = Link::to(transport.clone(), address.clone(), recipient, limit);
    match peer::change(&mut link, (member, role), ASK_FOR).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(refusal)) if for_now(&refusal) => Err(Asked::Again(refusal)),
        Ok(Err(refusal)) => Err(Asked::Refused(refusal)),
        Err(error) => Err(Asked::Again(format!(
            "ERR the leader did not answer; try again ({error})"
        ))),
    }
}

/// Where a member asks for a change: its id, every member's Raft address,
/// its frame limit and its transport.
pub(super) type Asker<'a, T> = (u64, &'a std::collections::BTreeMap<u64, String>, u32, &'a T);

/// Gives member `member` `role`: on `raft` when the asking member leads,
/// otherwise asked of the leader it knows. While no leader is known, or
/// the one asked (this one included) no longer leads, cannot reach a quorum
/// or does not answer (a leadership just changing), it asks again for up
/// to [`TRY_FOR`]: a change already made then answers once confirmed, as
/// the member holds its role.
///
/// # Errors
/// The leader's refusal, or still no leader known, confirmed or answering.
pub(super) async fn asked<T: Transport, SM>(
    raft: &Raft<Config, SM>,
    (own, peers, limit, transport): Asker<'_, T>,
    change_asked: (u64, Role),
) -> Result<(), String>
where
    SM: RaftStateMachine<Config>,
{
    let started = Instant::now();
    loop {
        let leader = raft.metrics().borrow_watched().current_leader;
        let outcome = match leader {
            // A leader handing leadership on still sees itself leading,
            // though its Raft refuses the change as led elsewhere.
            Some(leader) if leader == own => {
                let reach = Reach {
                    own: Recipient {
                        group: wire::group_id(peers),
                        member: own,
                    },
                    peers,
                    transport,
                };
                match change(raft, &reach, change_asked).await {
                    Err(refusal) if for_now(&refusal) => Err(Asked::Again(refusal)),
                    outcome => outcome.map_err(Asked::Refused),
                }
            }
            Some(leader) => ask_leader((peers, limit, transport), leader, change_asked).await,
            None => Err(Asked::Again("ERR no leader is known; try again".to_owned())),
        };
        match outcome {
            Ok(()) => return Ok(()),
            Err(Asked::Again(_)) if started.elapsed() < TRY_FOR => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(Asked::Again(refusal) | Asked::Refused(refusal)) => return Err(refusal),
        }
    }
}
