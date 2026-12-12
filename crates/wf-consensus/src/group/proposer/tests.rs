use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use openraft::impls::Membership;
use openraft::impls::leader_id_adv::LeaderId;
use openraft::raft::ClientWriteResult;
use openraft::raft::responder::Responder;
use openraft::{Instant, LogId, RaftMetrics, StoredMembership};

use super::super::Config;
use super::heard;
use super::responder::{BatchCommit, GroupResponder, LaneTracker};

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

#[test]
fn group_responder_and_lane_tracker_preserve_fifo_and_fail_stop() {
    let lanes = Arc::new(LaneTracker::default());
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
    drop(r_drop);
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
