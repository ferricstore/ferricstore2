//! The old values of a Flow that finished and went to disk before its shard
//! heard which of them are gone (ADR-069).

use std::time::Duration;

use wf_application::commands::queue::Partition;
use wf_consensus::group::OLD_VALUES;

use super::super::super::super::command::Logged;
use super::super::super::{ShardState, flow_key};
use super::freed::FLOW;
use super::pair::{PARTITION, Pair, Shard, TestResult, records};

/// How far the Flow's way to disk is when the shard hears of its values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    /// Its image is written, but the shard has no answer yet.
    Sent,
    /// It is there.
    Done,
    /// It is there, and was read back for the round.
    Read,
}

const WAYS: [Way; 3] = [Way::Sent, Way::Done, Way::Read];

impl Way {
    fn take(self, state: &mut ShardState) -> TestResult {
        state.cool();
        if self != Self::Sent {
            state.settle_cold(Duration::from_secs(20));
        }
        if self == Self::Read {
            let key = flow_key(Partition::parse(PARTITION), FLOW.to_vec());
            state.warm(&key).map_err(|why| why.to_string())?;
        }
        Ok(())
    }
}

/// The versions of the payload that the Flow has on disk of those replaced.
fn on_disk(state: &mut ShardState) -> TestResult<Vec<u64>> {
    state.cool();
    state.settle_noted_by(None, Duration::from_secs(20));
    let key = flow_key(Partition::parse(PARTITION), FLOW.to_vec());
    if state.records.in_memory().next().is_some() {
        return Err("it stays in memory".into());
    }
    let entry = state.seen(&key).ok_or("it is not on disk")?;
    let kept = entry.meta.as_deref().ok_or("no fields")?.retained.keys();
    Ok(kept.map(|(_, _, version)| *version).collect())
}

/// `Pair` with a Flow that is leased and keeps an old payload that no event
/// names once it finished.
fn leased(mut pair: Pair) -> TestResult<Pair> {
    pair.with_few_events()?;
    pair.pay(5)?;
    pair.claim()?;
    Ok(pair)
}

#[test]
fn a_member_that_has_it_on_disk_frees_what_its_leader_says() -> TestResult {
    for way in WAYS {
        let mut pair = leased(Pair::grouped(OLD_VALUES)?)?;
        let (log, refused) = pair.lead(Some(FLOW), "FLOW.COMPLETE", pair.leased()?)?;
        assert_eq!(refused, None);
        // The round is more than one entry of the group's log: the values are
        // in the last.
        let mut records = records(log)?;
        let last = records.pop().ok_or("nothing logged")?;
        assert!(matches!(
            Logged::decode(&last),
            Some(Logged::Unnamed { .. })
        ));
        for record in records {
            let logged = Logged::decode(&record).ok_or("not decoded")?;
            pair.member.state.apply(&logged)?;
        }
        way.take(&mut pair.member.state)?;
        let logged = Logged::decode(&last).ok_or("not decoded")?;
        pair.member.state.apply(&logged)?;
        let [leader, member] = [&mut pair.leader, &mut pair.member];
        assert_eq!(on_disk(&mut leader.state)?, Vec::<u64>::new());
        assert_eq!(on_disk(&mut member.state)?, Vec::<u64>::new(), "{way:?}");
    }
    Ok(())
}

#[test]
fn a_node_of_its_own_frees_what_its_log_brought_back_on_disk() -> TestResult {
    for way in WAYS {
        let mut pair = leased(Pair::new()?)?;
        pair.run_on(Some(FLOW), "FLOW.COMPLETE", pair.leased()?)?;
        // This one read the log, and moved what finished to disk on the way.
        let mut again = std::mem::replace(&mut pair.member, Shard::new()?);
        way.take(&mut again.state)?;
        again.state.go_live();
        assert_eq!(on_disk(&mut pair.leader.state)?, Vec::<u64>::new());
        assert_eq!(on_disk(&mut again.state)?, Vec::<u64>::new(), "{way:?}");
    }
    Ok(())
}
