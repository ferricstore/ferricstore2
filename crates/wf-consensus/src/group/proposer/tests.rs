use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use openraft::errors::{ClientWriteError, ForwardReason, ForwardToLeader};
use openraft::impls::Membership;
use openraft::impls::leader_id_adv::LeaderId;
use openraft::raft::ClientWriteResult;
use openraft::raft::responder::Responder;
use openraft::{Instant, LogId, RaftMetrics, StoredMembership};

use super::super::Config;
use super::responder::{BatchCommit, GroupResponder, LaneTracker, SlotOutcome};
use super::{heard, leads};

use openraft::type_config::alias::VoteOf;

type Moment = openraft::type_config::alias::InstantOf<Config>;

/// Member 1's metrics in a group of `voters`, led by `leader`, last
/// acknowledged by a quorum `acked` ago.
fn metrics(voters: &[u64], leader: u64, acked: Option<Duration>) -> RaftMetrics<Config> {
    let mut metrics = RaftMetrics::new_initial(1);
    metrics.current_leader = Some(leader);
    let ids: BTreeSet<u64> = voters.iter().copied().collect();
    metrics.membership_config = Arc::new(StoredMembership::new(
        None,
        Membership::new_with_defaults(vec![ids], []),
    ));
    metrics.last_quorum_acked = acked.map(|ago| (Moment::now() - ago).into());
    metrics
}

/// A leader proposes while a quorum acknowledged it within half its lease,
/// and waits otherwise; a leader alone needs no quorum, and a member that
/// does not lead has nothing to wait for.
#[test]
fn a_leader_proposes_while_a_quorum_heard_it_lately() {
    let group = [1, 2, 3];
    assert!(heard(&metrics(&group, 1, Some(Duration::ZERO))));
    assert!(heard(&metrics(&group, 1, Some(Duration::from_millis(400)))));
    assert!(!heard(&metrics(
        &group,
        1,
        Some(Duration::from_millis(600))
    )));
    assert!(!heard(&metrics(&group, 1, None)));
    assert!(!heard(&metrics(&[1, 2], 1, None)));
    assert!(heard(&metrics(&[1], 1, None)));
    assert!(heard(&metrics(&group, 2, None)));
}

/// A member leads in the term its core is in. The vote in its metrics is the
/// one its disk saved last, which at first is still the one it stood for
/// election with, or that of the term before.
#[test]
fn a_leader_whose_disk_has_not_saved_its_last_vote_proposes() {
    let mut leading = metrics(&[1, 2, 3], 1, Some(Duration::ZERO));
    leading.current_term = 4;
    for saved in [
        VoteOf::<Config>::new_committed(4, 1),
        VoteOf::<Config>::new(4, 1),
        VoteOf::<Config>::new_committed(3, 2),
    ] {
        leading.vote = saved;
        assert!(leads(&leading, 4), "{saved:?}");
        assert!(!leads(&leading, 3), "{saved:?}");
        assert!(!leads(&leading, 5), "{saved:?}");
    }
    let mut following = metrics(&[1, 2, 3], 2, None);
    following.current_term = 4;
    following.vote = VoteOf::<Config>::new_committed(4, 1);
    assert!(!leads(&following, 4));
}

/// The round was counted already, and a member that is to hand leadership on
/// waits for every round counted.
#[test]
fn a_round_refused_since_the_proposer_stopped_is_lost() {
    let (rounds, queue) = tokio::sync::mpsc::unbounded_channel();
    let proposer = super::Proposer {
        epoch: 7,
        rounds,
        handed: Arc::default(),
        leader_term: Arc::default(),
    };
    drop(queue);
    let refused = Arc::new(Mutex::new(0));
    let done = || -> super::Committed {
        let refused = Arc::clone(&refused);
        Box::new(move |result| {
            if result.is_err() {
                *refused.lock().unwrap_or_else(PoisonError::into_inner) += 1;
            }
        })
    };
    proposer.propose(0, None, done());
    assert!(!proposer.handed.lost(), "it changes nothing");
    proposer.propose(0, Some(b"round".to_vec()), done());
    assert!(proposer.handed.lost());
    assert_eq!(*refused.lock().unwrap_or_else(PoisonError::into_inner), 2);
}

#[test]
fn group_responder_and_lane_tracker_preserve_fifo_and_fail_stop() {
    let handed = Arc::new(super::Handed::default());
    let lanes = Arc::new(LaneTracker::of(Arc::clone(&handed)));
    let log: Arc<Mutex<Vec<(u16, u8, bool)>>> = Arc::new(Mutex::new(Vec::new()));
    let push = |lane: u16, tag: u8| -> super::Committed {
        let log = Arc::clone(&log);
        Box::new(move |res| {
            log.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((lane, tag, res.is_ok()));
        })
    };

    // Batch 1: lane 0 write (slot 0), lane 1 write (slot 1), lane 0 read-only (None).
    let batch = BatchCommit::new(2, Arc::clone(&lanes));
    let mut r0 = GroupResponder::<ClientWriteResult<Config>>::new(Arc::clone(&batch), 0);
    let mut r1 = GroupResponder::<ClientWriteResult<Config>>::new(Arc::clone(&batch), 1);

    // Commit slot 1 before attach to verify pre-attach resolution.
    let commit_id = LogId::new(
        LeaderId {
            term: 1,
            node_id: 1,
        },
        1,
    );
    r1.on_commit(commit_id);
    lanes.attach_batch(
        vec![
            (0, push(0, 1), Some(0)),
            (1, push(1, 1), Some(1)),
            (0, push(0, 2), None),
        ],
        Some(&batch),
        None,
    );
    // Lane 1 resolved immediately; lane 0 read waits behind lane 0 write.
    assert_eq!(
        *log.lock().unwrap_or_else(PoisonError::into_inner),
        vec![(1, 1, true)]
    );

    // Committing lane 0 write releases both lane 0 write and its queued read in order.
    r0.on_commit(commit_id);
    assert_eq!(
        *log.lock().unwrap_or_else(PoisonError::into_inner),
        vec![(1, 1, true), (0, 1, true), (0, 2, true)]
    );

    // Dropping an uncommitted responder fails its round and poisons later rounds on that lane.
    let batch2 = BatchCommit::new(1, Arc::clone(&lanes));
    let r_drop = GroupResponder::<ClientWriteResult<Config>>::new(Arc::clone(&batch2), 0);
    lanes.attach_batch(
        vec![(0, push(0, 3), Some(0)), (0, push(0, 4), None)],
        Some(&batch2),
        None,
    );
    assert!(!handed.lost());
    drop(r_drop);
    assert!(handed.lost(), "no round is waited for after that");
    assert_eq!(
        *log.lock().unwrap_or_else(PoisonError::into_inner),
        vec![
            (1, 1, true),
            (0, 1, true),
            (0, 2, true),
            (0, 3, false),
            (0, 4, false),
        ]
    );
}

#[test]
fn group_responder_on_complete_classifies_errors_and_poisons_lane() {
    type LaneOutcomes = Arc<Mutex<Vec<(u16, Result<(), String>)>>>;

    let lanes = Arc::new(LaneTracker::default());
    let batch = BatchCommit::new(3, Arc::clone(&lanes));

    let r_lease = GroupResponder::<ClientWriteResult<Config>>::new(Arc::clone(&batch), 0);
    let mut lease_fwd = ForwardToLeader::<Config>::empty();
    lease_fwd.reason = ForwardReason::LeaseExpired;
    r_lease.on_complete(Err(ClientWriteError::ForwardToLeader(lease_fwd)));
    assert!(matches!(
        batch.first_outcome(),
        Some(SlotOutcome::LeaseExpired)
    ));

    let r_fwd = GroupResponder::<ClientWriteResult<Config>>::new(Arc::clone(&batch), 1);
    let mut other_fwd = ForwardToLeader::<Config>::empty();
    other_fwd.leader_id = Some(2);
    r_fwd.on_complete(Err(ClientWriteError::ForwardToLeader(other_fwd)));

    let r_failed = GroupResponder::<ClientWriteResult<Config>>::new(Arc::clone(&batch), 2);
    let err: ClientWriteError<Config> = ClientWriteError::ChangeMembershipError(
        openraft::errors::ChangeMembershipError::EmptyMembership(
            openraft::errors::EmptyMembership {},
        ),
    );
    r_failed.on_complete(Err(err));

    let outcomes: LaneOutcomes = Arc::new(Mutex::new(Vec::new()));
    let push = |lane: u16| -> super::Committed {
        let outcomes = Arc::clone(&outcomes);
        Box::new(move |res| {
            outcomes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((lane, res));
        })
    };
    lanes.attach_batch(
        vec![
            (0, push(0), Some(1)),
            (0, push(0), None),
            (1, push(1), Some(2)),
        ],
        Some(&batch),
        None,
    );
    let results = outcomes.lock().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(results.len(), 3);
    assert!(results.first().is_some_and(|(l, r)| *l == 0 && r.is_err()));
    assert!(results.get(1).is_some_and(|(l, r)| *l == 0 && r.is_err()));
    assert!(results.get(2).is_some_and(|(l, r)| *l == 1 && r.is_err()));
}

/// A round with changes is counted as it is handed on, the machine holding
/// it already; a round without changes changed nothing and is not
/// (ADR-041). A round the proposer can no longer take is counted still:
/// the machine holds it.
#[test]
fn rounds_with_changes_are_counted_as_they_are_handed_on() {
    let handed = Arc::new(super::Handed::default());
    let leader_term = Arc::new(std::sync::atomic::AtomicU64::new(4));
    let (rounds, mut queue) = tokio::sync::mpsc::unbounded_channel();
    let proposer = super::Proposer {
        epoch: 7,
        rounds,
        handed: Arc::clone(&handed),
        leader_term: Arc::clone(&leader_term),
    };
    proposer.propose(2, Some(b"round".to_vec()), Box::new(drop));
    proposer.propose(2, None, Box::new(drop));
    proposer.propose_prepared(3, Some(proposer.prepare(&[b"other"])), Box::new(drop));
    assert_eq!(handed.total(), 2);
    assert_eq!(queue.try_recv().ok().and_then(|r| r.term), Some(4));
    assert_eq!(queue.try_recv().ok().and_then(|r| r.term), None);
    assert_eq!(queue.try_recv().ok().and_then(|r| r.term), Some(4));
    // Clearing leader_term stamps subsequent write rounds as unpromoted (`None`).
    leader_term.store(0, std::sync::atomic::Ordering::Release);
    proposer.propose(2, Some(b"demoted".to_vec()), Box::new(drop));
    assert_eq!(queue.try_recv().ok().and_then(|r| r.term), None);
    assert_eq!(handed.total(), 3);
    drop(queue);
    let refused = Arc::new(Mutex::new(None));
    let told = Arc::clone(&refused);
    proposer.propose(
        2,
        Some(b"late".to_vec()),
        Box::new(move |outcome| {
            *told.lock().unwrap_or_else(PoisonError::into_inner) = Some(outcome);
        }),
    );
    assert_eq!(handed.total(), 4);
    let outcome = refused
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    assert!(matches!(outcome, Some(Err(_))), "{outcome:?}");
}
