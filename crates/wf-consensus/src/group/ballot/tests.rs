use openraft::impls::Vote;
use openraft::raft::AppendEntriesRequest;
use wf_ports::consensus::log::EntryId;

use super::super::testing::runs;
use super::super::{Config, codec};
use super::{Ballot, Standing};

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
    ballot.catch_up(4);
    assert!(!ballot.votes());
    // Nothing to wait for yet: no leader has said where it committed.
    assert!(!ballot.applied(Some(100)));
    ballot.hear(&heartbeat(4, 2, Some((4, 9))));
    assert!(!ballot.applied(None));
    assert!(!ballot.applied(Some(8)));
    assert!(!ballot.votes());
    assert!(ballot.applied(Some(9)));
    assert!(ballot.votes());
}

#[test]
fn a_point_heard_before_every_member_answered_counts_once_it_did() {
    let ballot = Ballot::new(true);
    ballot.hear(&heartbeat(4, 2, Some((4, 9))));
    assert!(!ballot.applied(Some(9)));
    ballot.catch_up(4);
    assert!(ballot.applied(Some(9)));
}

#[test]
fn only_an_own_term_commit_from_a_leader_at_the_asked_term_lets_it_vote() {
    let ballot = Ballot::new(true);
    ballot.catch_up(4);
    for ignored in [
        // A leader below every other member's term may be stale.
        heartbeat(3, 2, Some((3, 9))),
        // A commit point from an earlier term may not cover every committed
        // entry yet; nor may no commit point.
        heartbeat(5, 2, Some((4, 9))),
        heartbeat(5, 2, None),
    ] {
        ballot.hear(&ignored);
        assert!(!ballot.applied(Some(100)));
    }
    ballot.hear(&heartbeat(4, 2, Some((4, 9))));
    assert!(ballot.applied(Some(9)));
}

#[test]
fn a_leader_s_first_point_holds_until_a_later_leader_s_replaces_it() {
    // Writes under one leader do not move the point.
    let ballot = Ballot::new(true);
    ballot.catch_up(4);
    ballot.hear(&heartbeat(4, 2, Some((4, 9))));
    ballot.hear(&heartbeat(4, 2, Some((4, 50))));
    assert!(ballot.applied(Some(9)));
    // A later leader's point replaces it.
    let ballot = Ballot::new(true);
    ballot.catch_up(4);
    ballot.hear(&heartbeat(4, 2, Some((4, 9))));
    ballot.hear(&heartbeat(6, 3, Some((6, 50))));
    assert!(!ballot.applied(Some(49)));
    assert!(ballot.applied(Some(50)));
}

/// One call a member's join task or peer server makes on its ballot.
#[derive(Clone, Copy, Debug)]
enum Call {
    Open,
    CatchUp(u64),
    /// A heartbeat from member 2 at a term, with its commit point as (the
    /// term that wrote it, the member that wrote it, its index).
    Hear(u64, Option<(u64, u64, u64)>),
    Applied(Option<u64>),
}

/// Calls over terms 4 and 5, and commit points at 8 and 9 written by
/// members 2 and 3: each comparison the rule makes falls both ways.
fn calls() -> Vec<Call> {
    let points = [4, 5].into_iter().flat_map(|written| {
        [
            (written, 2, 8),
            (written, 2, 9),
            (written, 3, 8),
            (written, 3, 9),
        ]
    });
    let mut calls = vec![
        Call::Open,
        Call::Applied(None),
        Call::Applied(Some(8)),
        Call::Applied(Some(9)),
    ];
    for term in [4, 5] {
        calls.push(Call::CatchUp(term));
        calls.push(Call::Hear(term, None));
        calls.extend(points.clone().map(|point| Call::Hear(term, Some(point))));
    }
    calls
}

/// The commit point a heartbeat from `leader` at `term` carries as its
/// own: one that leader wrote in that term. Only such a point may let a
/// member that lost its log vote (ADR-019).
fn own_point(term: u64, leader: u64, commit: Option<(u64, u64, u64)>) -> Option<u64> {
    commit
        .filter(|&(written, node, _)| written == term && node == leader)
        .map(|(_, _, index)| index)
}

#[test]
fn every_run_of_calls_leaves_it_as_its_proven_twin_leaves_itself() {
    use wf_proofs::ballot::{Ballot as Twin, Standing as TwinStanding};
    // The twin's name for each standing.
    let mirror = |standing: Standing| match standing {
        Standing::Votes => TwinStanding::Votes,
        Standing::Asking => TwinStanding::Asking,
        Standing::CatchingUp { term } => TwinStanding::CatchingUp { term },
    };
    // Makes `call` on both; what each `applied` answered, if it was that.
    let make = |real: &Ballot, twin: &mut Twin, call: Call| match call {
        Call::Open => {
            real.open();
            twin.open();
            None
        }
        Call::CatchUp(term) => {
            real.catch_up(term);
            twin.catch_up(term);
            None
        }
        Call::Hear(term, commit) => {
            real.hear(&heartbeat_from(term, 2, commit));
            twin.hear(term, own_point(term, 2, commit));
            None
        }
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
                let point = real.state().point;
                assert_eq!(standing, twin.standing, "fresh {fresh}, {run:?}");
                assert_eq!(point, twin.point, "fresh {fresh}, {run:?}");
                assert_eq!(real.votes(), twin.votes(), "fresh {fresh}, {run:?}");
            }
        });
    }
}
