use std::collections::BTreeMap;

use openraft::impls::leader_id_adv::LeaderId;
use openraft::{LogId, Membership, StoredMembership};

use super::*;

const ANY: fn(u64) -> bool = |_| false;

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
    assert_eq!(pick_handover(&stale, 1, None, ANY), Some(3));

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
    assert_eq!(pick_handover(&fresh, 1, None, ANY), Some(2));
    assert_eq!(pick_handover(&fresh, 1, Some(2), ANY), Some(3));
    assert_eq!(pick_handover(&fresh, 1, Some(3), ANY), Some(2));
    // One with room comes first, but not one that does not answer.
    assert_eq!(pick_handover(&fresh, 1, None, |voter| voter == 3), Some(3));
    assert_eq!(pick_handover(&stale, 1, None, |voter| voter == 2), Some(3));

    // With only one other voter, rotation still selects that voter.
    let pair = metrics_with(&[1, 2], &[(2, 50)], &[(2, Duration::from_millis(10))]);
    assert_eq!(pick_handover(&pair, 1, Some(2), ANY), Some(2));
}

#[test]
fn one_with_room_that_is_behind_comes_after_one_that_holds_everything() {
    let moment = Duration::from_millis(10);
    let mut metrics = metrics_with(
        &[1, 2, 3],
        &[(2, 100), (3, 95)],
        &[(2, moment), (3, moment)],
    );
    metrics.cluster_committed = Some(log_id(100));
    let room = |voter| voter == 3;
    assert_eq!(pick_handover(&metrics, 1, None, room), Some(2));
    metrics.cluster_committed = Some(log_id(95));
    assert_eq!(pick_handover(&metrics, 1, None, room), Some(3));
}

/// A leader that hands on and is elected again itself served clients in
/// between, so what they brought is to be committed first once more.
#[test]
fn a_leader_waits_again_for_its_last_rounds_in_a_new_term() -> std::io::Result<()> {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_time().start_paused(true).build()?;
    runtime.block_on(async {
        let mut handing = HandingOn::default();
        assert_eq!(handing.now(1, Some(2)), None);
        tokio::time::advance(SETTLED).await;
        assert_eq!(handing.now(1, Some(2)), Some(2));
        assert_eq!(handing.now(1, Some(3)), None, "it was just asked");
        tokio::time::advance(HAND_AGAIN).await;
        assert_eq!(handing.now(2, Some(3)), None, "in a new term");
        tokio::time::advance(SETTLED).await;
        assert_eq!(handing.now(2, None), None, "something came");
        assert_eq!(handing.now(2, Some(3)), None);
        tokio::time::advance(SETTLED).await;
        assert_eq!(handing.now(2, Some(3)), Some(3));
    });
    Ok(())
}
