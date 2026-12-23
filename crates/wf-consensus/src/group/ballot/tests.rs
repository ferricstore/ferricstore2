use openraft::impls::Vote;
use openraft::raft::AppendEntriesRequest;
use wf_ports::consensus::log::EntryId;

use super::super::testing::runs;
use super::super::wire::Leader;
use super::super::{Config, codec};
use super::{Ballot, Standing};

/// The leader id of member `member` at `term`.
const fn leader(term: u64, member: u64) -> Leader {
    Leader { term, member }
}

/// A heartbeat from member `leader` at `term`, with its commit point as
/// (the term that wrote it, its index).
fn heartbeat(term: u64, leader: u64, commit: Option<(u64, u64)>) -> AppendEntriesRequest<Config> {
    heartbeat_from(
        term,
        leader,
        commit.map(|(written, index)| (written, leader, index)),
    )
}

/// A heartbeat from member `leader` at `term`, with its commit point as
/// (the term that wrote it, the member that wrote it, its index).
fn heartbeat_from(
    term: u64,
    leader: u64,
    commit: Option<(u64, u64, u64)>,
) -> AppendEntriesRequest<Config> {
    AppendEntriesRequest {
        vote: Vote::new_committed(term, leader),
        prev_log_id: None,
        entries: Vec::new(),
        leader_commit: commit.map(|(written, node, index)| {
            codec::log_id(EntryId {
                term: written,
                node,
                index,
            })
        }),
    }
}

#[test]
fn a_member_with_a_log_votes_and_one_without_waits_to_be_settled() {
    assert!(Ballot::new(false).votes());
    let fresh = Ballot::new(true);
    assert!(!fresh.votes());
    assert!(!fresh.applied(Some(u64::MAX)));
    fresh.open();
    assert!(fresh.votes());
}

#[test]
fn a_member_that_lost_its_log_votes_once_it_applied_a_current_leader_s_commit() {
    let ballot = Ballot::new(true);
    ballot.catch_up(leader(4, 2));
    assert!(!ballot.votes());
    // Nothing to wait for yet: no leader has said where it committed.
    assert!(!ballot.applied(Some(100)));
    assert!(ballot.take(&heartbeat(4, 2, Some((4, 9)))).is_ok());
    assert!(!ballot.applied(None));
    assert!(!ballot.applied(Some(8)));
    assert!(!ballot.votes());
    assert!(ballot.applied(Some(9)));
    assert!(ballot.votes());
}

/// A member that may have lost its log takes no entries before every
/// other member answered it, and keeps no commit point from them: its
/// acknowledgment would count toward a commit as its vote would toward an
/// election (ADR-042).
#[test]
fn a_member_takes_nothing_before_every_member_answered() {
    let ballot = Ballot::new(true);
    for (term, member) in [(1, 1), (4, 2), (9, 9)] {
        assert!(ballot.admits(&Vote::new_committed(term, member)).is_err());
        assert!(
            ballot
                .take(&heartbeat(term, member, Some((term, 9))))
                .is_err()
        );
    }
    ballot.catch_up(leader(4, 2));
    assert!(!ballot.applied(Some(100)));
}

/// Once every other member answered, a member that lost its log takes
/// entries only from a leader at least as new as the newest vote they
/// hold, which its lost vote was no newer than (ADR-042). A member with
/// the mark takes any: its Raft decides, on its own vote.
#[test]
fn a_member_that_lost_its_log_takes_only_a_leader_as_new_as_every_vote() {
    let ballot = Ballot::new(true);
    ballot.catch_up(leader(5, 3));
    // An older term, and an earlier leader of the same term (OpenRaft's
    // leader_id_adv lets a member lead a term another led).
    for (term, member) in [(4, 9), (5, 2), (1, 1)] {
        assert!(ballot.admits(&Vote::new_committed(term, member)).is_err());
        assert!(
            ballot
                .take(&heartbeat(term, member, Some((term, 9))))
                .is_err()
        );
    }
    assert!(!ballot.applied(Some(100)));
    for (term, member) in [(5, 3), (5, 4), (6, 1)] {
        assert!(ballot.admits(&Vote::new_committed(term, member)).is_ok());
    }
    assert!(ballot.take(&heartbeat(5, 3, Some((5, 9)))).is_ok());
    assert!(ballot.applied(Some(9)));
    assert!(ballot.admits(&Vote::new_committed(1, 1)).is_ok());
    assert!(
        Ballot::new(false)
            .admits(&Vote::new_committed(1, 1))
            .is_ok()
    );
    let opened = Ballot::new(true);
    opened.open();
    assert!(opened.admits(&Vote::new_committed(1, 1)).is_ok());
}

#[test]
fn only_an_own_term_commit_from_a_leader_at_the_asked_term_lets_it_vote() {
    let ballot = Ballot::new(true);
    ballot.catch_up(leader(4, 2));
    for ignored in [
        // A leader below the newest vote may be stale.
        heartbeat(3, 2, Some((3, 9))),
        // A commit point from an earlier term may not cover every committed
        // entry yet; nor may no commit point.
        heartbeat(5, 2, Some((4, 9))),
        heartbeat(5, 2, None),
    ] {
        let _refused_or_not = ballot.take(&ignored);
        assert!(!ballot.applied(Some(100)));
    }
    assert!(ballot.take(&heartbeat(4, 2, Some((4, 9)))).is_ok());
    assert!(ballot.applied(Some(9)));
}

#[test]
fn a_leader_s_first_point_holds_until_a_later_leader_s_replaces_it() {
    // Writes under one leader do not move the point.
    let ballot = Ballot::new(true);
    ballot.catch_up(leader(4, 2));
    assert!(ballot.take(&heartbeat(4, 2, Some((4, 9)))).is_ok());
    assert!(ballot.take(&heartbeat(4, 2, Some((4, 50)))).is_ok());
    assert!(ballot.applied(Some(9)));
    // A later leader's point replaces it: one of a later term, or a later
    // leader of the same term.
    for (term, member) in [(6, 3), (4, 3)] {
        let ballot = Ballot::new(true);
        ballot.catch_up(leader(4, 2));
        assert!(ballot.take(&heartbeat(4, 2, Some((4, 9)))).is_ok());
        assert!(
            ballot
                .take(&heartbeat(term, member, Some((term, 50))))
                .is_ok()
        );
        assert!(!ballot.applied(Some(49)));
        assert!(ballot.applied(Some(50)));
    }
}

/// One call a member's join task or peer server makes on its ballot.
#[derive(Clone, Copy, Debug)]
enum Call {
    Open,
    CatchUp(Leader),
    Admits(Leader),
    /// A heartbeat from a leader, with its commit point as (the term that
    /// wrote it, the member that wrote it, its index).
    Take(Leader, Option<(u64, u64, u64)>),
    Applied(Option<u64>),
}

/// Leaders of terms 4 and 5: members 2 and then 3 led term 4 (`OpenRaft`'s
/// `leader_id_adv`), and member 2 led term 5.
const LEADERS: [Leader; 3] = [leader(4, 2), leader(4, 3), leader(5, 2)];

/// Calls over those leaders, with commit points at 8 and 9 that each
/// wrote and one another wrote: each comparison the rule makes falls both
/// ways.
fn calls() -> Vec<Call> {
    let mut calls = vec![
        Call::Open,
        Call::Applied(None),
        Call::Applied(Some(8)),
        Call::Applied(Some(9)),
    ];
    for at in LEADERS {
        let other = if at.member == 2 { 3 } else { 2 };
        calls.extend([
            Call::CatchUp(at),
            Call::Admits(at),
            Call::Take(at, None),
            Call::Take(at, Some((at.term, at.member, 8))),
            Call::Take(at, Some((at.term, at.member, 9))),
            Call::Take(at, Some((at.term, other, 9))),
        ]);
    }
    calls
}

/// The commit point a heartbeat from `leader` carries as its own: one that
/// leader wrote in its term. Only such a point may let a member that lost
/// its log vote (ADR-019).
fn own_point(leader: Leader, commit: Option<(u64, u64, u64)>) -> Option<u64> {
    commit
        .filter(|&(written, node, _)| written == leader.term && node == leader.member)
        .map(|(_, _, index)| index)
}

#[test]
fn every_run_of_calls_leaves_it_as_its_proven_twin_leaves_itself() {
    use wf_proofs::ballot::{Ballot as Twin, Standing as TwinStanding};
    let pair = |at: Leader| (at.term, at.member);
    // The twin's name for each standing.
    let mirror = |standing: Standing| match standing {
        Standing::Votes => TwinStanding::Votes,
        Standing::Asking => TwinStanding::Asking,
        Standing::CatchingUp { newest } => TwinStanding::CatchingUp {
            newest: pair(newest),
        },
    };
    // Makes `call` on both; what each answered, if it answers.
    let make = |real: &Ballot, twin: &mut Twin, call: Call| match call {
        Call::Open => {
            real.open();
            twin.open();
            None
        }
        Call::CatchUp(newest) => {
            real.catch_up(newest);
            twin.catch_up(pair(newest));
            None
        }
        Call::Admits(at) => Some((
            real.admits(&Vote::new_committed(at.term, at.member))
                .is_ok(),
            twin.admits(pair(at)),
        )),
        Call::Take(at, commit) => Some((
            real.take(&heartbeat_from(at.term, at.member, commit))
                .is_ok(),
            twin.take(pair(at), own_point(at, commit)),
        )),
        Call::Applied(applied) => Some((real.applied(applied), twin.applied(applied))),
    };
    let calls = calls();
    for fresh in [false, true] {
        runs(&calls, 4, &mut Vec::new(), &mut |run| {
            let real = Ballot::new(fresh);
            let mut twin = Twin::new(fresh);
            for &call in run {
                let answers = make(&real, &mut twin, call);
                let (real_answer, twin_answer) = (answers.map(|(a, _)| a), answers.map(|(_, b)| b));
                assert_eq!(real_answer, twin_answer, "fresh {fresh}, {run:?}");
                let standing = mirror(real.state().standing);
                let point = real.state().point.map(|(at, index)| (pair(at), index));
                assert_eq!(standing, twin.standing, "fresh {fresh}, {run:?}");
                assert_eq!(point, twin.point, "fresh {fresh}, {run:?}");
                assert_eq!(real.votes(), twin.votes(), "fresh {fresh}, {run:?}");
            }
        });
    }
}

/// Entries that follow another first entry than the data this member holds
/// are another group's (ADR-052), whoever leads and however the request names
/// that entry; those that follow the data are its group's.
#[test]
fn a_member_with_data_takes_only_the_entries_that_follow_it() {
    let at = |term, node, index| codec::log_id(EntryId { term, node, index });
    let blank = |log_id| openraft::Entry {
        log_id,
        payload: openraft::EntryPayload::Blank,
    };
    let append = |prev_log_id, entries| AppendEntriesRequest::<Config> {
        prev_log_id,
        entries,
        ..heartbeat(1, 2, None)
    };
    let data = at(0, u64::MAX, 0);
    let formed = at(0, 2, 0);
    let ballot = Ballot::new(false);
    let after = append(Some(formed), vec![blank(at(1, 2, 1))]);
    assert!(ballot.take(&after).is_ok(), "nothing in its place");
    ballot.starts(at(3, 1, 9));
    assert!(ballot.take(&after).is_ok(), "data past the first entry");
    ballot.starts(data);
    for refused in [
        after,
        append(Some(formed), Vec::new()),
        append(None, vec![blank(formed), blank(at(1, 2, 1))]),
    ] {
        assert!(ballot.take(&refused).is_err(), "{refused:?}");
    }
    for taken in [
        append(Some(data), vec![blank(at(1, 2, 1))]),
        append(Some(at(1, 2, 5)), vec![blank(at(1, 2, 6))]),
        append(None, Vec::new()),
    ] {
        assert!(ballot.take(&taken).is_ok(), "{taken:?}");
    }
}
