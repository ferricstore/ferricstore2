use std::collections::BTreeSet;

use openraft::impls::leader_id_adv::LeaderId;
use openraft::{LogId, Membership, StoredMembership};

use super::*;

/// Runs `test` on a runtime whose clock stands still but for what the test
/// moves it.
fn paused(test: impl Future<Output = ()>) -> std::io::Result<()> {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let runtime = runtime.enable_time().start_paused(true).build()?;
    runtime.block_on(test);
    Ok(())
}

const SECOND: Duration = Duration::from_secs(1);

#[test]
fn an_early_snapshot_waits_for_as_long_as_the_last_one_makes_it() -> std::io::Result<()> {
    paused(async {
        let mut last = Last::default();
        let over = |last: &Last| [Need::None, Need::Soon, Need::Now].map(|need| last.over(need));
        assert_eq!(over(&last), [false, true, true], "none was taken yet");
        last.ask(10);
        tokio::time::advance(SECOND).await;
        // Asked for again meanwhile, and not in place yet.
        last.ask(10);
        tokio::time::advance(SECOND * 2).await;
        last.at(10);
        assert_eq!(last.took, Duration::ZERO);
        last.at(30);
        assert_eq!(last.took, SECOND * 3);
        assert_eq!(over(&last), [false, false, false]);
        tokio::time::advance(SECOND * 3).await;
        assert_eq!(over(&last), [false, false, true], "as long as it took");
        tokio::time::advance(SECOND * 9).await;
        assert_eq!(over(&last), [false, true, true], "four times as long");
        // One that takes no time is still ten seconds apart from the next.
        last.ask(30);
        last.at(40);
        tokio::time::advance(SECOND * 9).await;
        assert_eq!(over(&last), [false, false, true]);
        tokio::time::advance(SECOND).await;
        assert_eq!(over(&last), [false, true, true]);
    })
}

#[test]
fn one_that_was_never_taken_holds_the_next_up_for_a_minute_at_the_most() -> std::io::Result<()> {
    paused(async {
        let mut last = Last::default();
        last.ask(10);
        tokio::time::advance(SECOND * 3_600).await;
        last.ask(10);
        last.at(20);
        assert_eq!(last.took, LONGEST);
    })
}

fn id(index: u64) -> LogId<LeaderId<u64, u64>> {
    let leader = LeaderId {
        term: 1,
        node_id: 1,
    };
    LogId::new(leader, index)
}

/// Member 1 of three, its snapshot at 50 and its log dropped up to `purged`,
/// led by `leader`, which knows that 2 holds up to 40 and 3 up to 20.
fn metrics(leader: u64, purged: Option<u64>) -> RaftMetrics<Config> {
    let mut metrics = RaftMetrics::new_initial(1);
    metrics.membership_config = Arc::new(StoredMembership::new(
        None,
        Membership::new_with_defaults(vec![BTreeSet::from([1, 2, 3])], []),
    ));
    metrics.current_leader = Some(leader);
    metrics.snapshot = Some(id(50));
    metrics.purged = purged.map(id);
    metrics.replication = (leader == 1).then(|| {
        let held = [(1, 60), (2, 40), (3, 20)];
        held.into_iter()
            .map(|(id_, at)| (id_, Some(id(at))))
            .collect()
    });
    metrics
}

#[test]
fn a_follower_lets_go_of_all_its_snapshot_holds() {
    let said = BTreeMap::new();
    assert_eq!(lets_go(&metrics(2, None), 1, &said), Some(50));
    assert_eq!(lets_go(&metrics(2, Some(30)), 1, &said), Some(50));
    assert_eq!(lets_go(&metrics(2, Some(50)), 1, &said), None);
    let mut none = metrics(2, None);
    none.snapshot = None;
    assert_eq!(lets_go(&none, 1, &said), None);
}

#[test]
fn a_leader_keeps_what_a_member_with_room_does_not_hold() {
    let room = |members: &[(u64, Left)]| members.iter().copied().collect::<BTreeMap<_, _>>();
    let both = room(&[(2, Left::AMPLE), (3, Left::AMPLE)]);
    assert_eq!(lets_go(&metrics(1, None), 1, &both), Some(20));
    assert_eq!(lets_go(&metrics(1, Some(20)), 1, &both), None);
    // One without room, or that said nothing lately, holds it up no more.
    let full = room(&[(2, Left::AMPLE), (3, Left::NONE)]);
    assert_eq!(lets_go(&metrics(1, None), 1, &full), Some(40));
    let silent = room(&[(2, Left::AMPLE)]);
    assert_eq!(lets_go(&metrics(1, None), 1, &silent), Some(40));
    assert_eq!(lets_go(&metrics(1, None), 1, &room(&[])), Some(50));
    // One that joins holds nothing yet.
    let joins = room(&[(2, Left::AMPLE), (4, Left::AMPLE)]);
    assert_eq!(lets_go(&metrics(1, None), 1, &joins), Some(0));
}
