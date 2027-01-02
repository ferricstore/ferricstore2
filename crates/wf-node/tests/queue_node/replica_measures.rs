//! What a group's members tell of themselves (ADR-051): the one that leads
//! counts what it decided and how far behind and silent the others are; one
//! that follows counts nothing, and tells its place and its Flows.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use wf_node::composition::{Measures, QueueNode};

use super::replica::{MEMBERS, open, peers, serving};
use super::{TestResult, create, directory};

const PATIENCE: Duration = Duration::from_secs(20);

/// Asks `node` until what it tells is `wanted`.
fn until(node: &QueueNode, what: &str, wanted: impl Fn(&Measures) -> bool) -> TestResult<Measures> {
    let end = Instant::now() + PATIENCE;
    loop {
        let measures = node.measure();
        if wanted(&measures) {
            return Ok(measures);
        }
        if Instant::now() > end {
            return Err(format!("not {what}: {measures:#?}").into());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// How the leader sees `member`: the entries it lacks, and its silence.
fn seen(measures: &Measures, member: u64) -> Option<(u64, Option<Duration>)> {
    let others = &measures.group.as_ref()?.others;
    let other = others.iter().find(|other| other.member == member)?;
    Some((other.behind, other.silent))
}

fn count(measures: &Measures, event: &str) -> u64 {
    let found = measures.events.iter().find(|(name, _)| *name == event);
    found.map_or(0, |(_, count)| *count)
}

fn waiting(measures: &Measures) -> u64 {
    measures.shards.iter().map(|shard| shard.waiting).sum()
}

#[test]
fn a_leader_tells_who_lags_and_only_it_counts_what_it_decided() -> TestResult {
    let path = directory("replica-measures")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let leader = serving(&nodes, "probe")?;
    let others: Vec<u64> = MEMBERS.into_iter().filter(|id| *id != leader).collect();
    let leading = nodes.get(&leader).ok_or("no leader")?;
    assert!(create(leading, &["a", "b"])?.iter().all(Result::is_ok));
    let told = until(leading, "caught up", |told| {
        others.iter().all(|other| {
            seen(told, *other).is_some_and(|(behind, silent)| {
                behind == 0 && silent.is_some_and(|for_| for_ < PATIENCE)
            })
        })
    })?;
    assert_eq!((count(&told, "created"), waiting(&told)), (3, 3));
    let place = told.group.clone().ok_or("no group")?;
    assert!(place.leads && place.votes && place.leader == Some(leader));
    assert_eq!(place.others.len(), 2, "itself is none of them: {place:?}");
    assert!(place.applied.is_some() && place.last_log >= place.applied);

    for id in &others {
        let following = nodes.get(id).ok_or("no follower")?;
        let told = until(following, "following", |told| waiting(told) == 3)?;
        assert_eq!(told.events.iter().map(|(_, count)| count).sum::<u64>(), 0);
        assert!(
            told.shards
                .iter()
                .all(|shard| shard.oldest_due_ms.is_some())
        );
        let own = told.group.ok_or("no group")?;
        assert!(!own.leads && own.votes && own.others.is_empty(), "{own:?}");
        assert_eq!((own.leader, own.term), (Some(leader), place.term));
    }

    // One member stops: it falls behind and silent, and the other does not.
    let (gone, stays) = (others[0], others[1]);
    drop(nodes.remove(&gone));
    let leading = nodes.get(&leader).ok_or("no leader")?;
    for id in ["c", "d", "e"] {
        assert!(create(leading, &[id])?.iter().all(Result::is_ok));
    }
    let quiet = Duration::from_millis(500);
    let told = until(leading, "lagging", |told| {
        seen(told, gone).is_some_and(|(_, silent)| silent.is_some_and(|for_| for_ > quiet))
            && seen(told, stays).is_some_and(|(behind, _)| behind == 0)
    })?;
    let (behind, _) = seen(&told, gone).ok_or("not seen")?;
    assert!(behind >= 3, "{told:#?}");

    // A leader that never heard from it says that, too.
    assert_eq!(leading.hand_over(PATIENCE), Some(stays));
    let next = nodes.get(&stays).ok_or("no next leader")?;
    let told = until(next, "leading", |told| {
        told.group.as_ref().is_some_and(|group| group.leads) && seen(told, gone).is_some()
    })?;
    let (behind, silent) = seen(&told, gone).ok_or("not seen")?;
    assert!(behind > 3 && silent.is_none(), "{told:#?}");
    Ok(())
}

/// A member that lost its data gives no vote until it has caught up
/// (ADR-019), and says so: a group that cannot elect a leader for want of its
/// vote would count three voters otherwise.
#[test]
fn a_member_that_lost_its_data_says_that_it_does_not_vote_yet() -> TestResult {
    let path = directory("replica-measures-lost")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let leader = serving(&nodes, "probe")?;
    let others: Vec<u64> = MEMBERS.into_iter().filter(|id| *id != leader).collect();
    let (gone, lost) = (others[0], others[1]);
    let votes = |measures: &Measures| measures.group.as_ref().is_some_and(|group| group.votes);

    // It asks every other member what it lost, and one of them is down.
    drop(nodes.remove(&gone));
    drop(nodes.remove(&lost));
    std::fs::remove_dir_all(path.join(format!("n{lost}")))?;
    nodes.insert(lost, open(&path, lost, &peers)?);
    let asking = nodes.get(&lost).ok_or("it did not start")?;
    assert!(!votes(&asking.measure()), "{:#?}", asking.measure());

    nodes.insert(gone, open(&path, gone, &peers)?);
    let back = nodes.get(&lost).ok_or("it is gone")?;
    let told = until(back, "voting", votes)?;
    assert!(told.group.is_some_and(|group| group.applied.is_some()));
    Ok(())
}
