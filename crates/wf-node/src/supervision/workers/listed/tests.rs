//! Who lives, what is whose, and what moves when (ADR-067).

mod bounds;
mod model;

use super::*;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Milliseconds after the node opened, on a wall that started at a million.
fn at(steady_ms: u64) -> Moment {
    Moment {
        steady_ms,
        wall_ms: steady_ms.saturating_add(1_000_000),
    }
}

fn names(names: &[&str]) -> Vec<Vec<u8>> {
    names.iter().map(|name| name.as_bytes().to_vec()).collect()
}

fn numbered(count: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|index| format!("p{index}").into_bytes())
        .collect()
}

fn beat(worker: &str, ttl_ms: u64, partitions: &[Vec<u8>]) -> Heartbeat {
    Heartbeat {
        pool: b"gpu".to_vec(),
        worker: worker.as_bytes().to_vec(),
        ttl_ms,
        partitions: partitions.to_vec(),
    }
}

fn leave(worker: &str) -> Leave {
    Leave {
        pool: b"gpu".to_vec(),
        worker: worker.as_bytes().to_vec(),
    }
}

fn list(limit: usize) -> List {
    List {
        pool: b"gpu".to_vec(),
        limit,
    }
}

/// A node that leads for so long that nobody of before is missing.
fn settled() -> Listed {
    Listed::since(0)
}
const LATER: u64 = 1_000_000;

#[test]
fn the_only_worker_has_all_it_names_in_its_order() -> TestResult {
    let mut listed = settled();
    let mine = names(&["b", "a", "c"]);
    let (told, own) = listed.beat(&beat("w1", 9_000, &mine), at(LATER))?;
    assert_eq!(own, mine);
    assert_eq!((told.workers, told.settling), (1, false));
    assert_eq!(told.epoch, LATER + 1_000_000);
    Ok(())
}

#[test]
fn a_partition_goes_only_to_a_worker_that_named_it() -> TestResult {
    let mut listed = settled();
    let (one, two) = (names(&["a", "b", "x"]), names(&["a", "b", "y"]));
    listed.beat(&beat("w1", 9_000, &one), at(LATER))?;
    let (_, second) = listed.beat(&beat("w2", 9_000, &two), at(LATER))?;
    let (_, first) = listed.beat(&beat("w1", 9_000, &one), at(LATER))?;
    assert!(first.contains(&b"x".to_vec()) && second.contains(&b"y".to_vec()));
    let mut all: Vec<_> = first.into_iter().chain(second).collect();
    all.sort();
    assert_eq!(all, names(&["a", "b", "x", "y"]), "each once");
    Ok(())
}

#[test]
fn pools_do_not_share_workers() -> TestResult {
    let mut listed = settled();
    let mine = names(&["a"]);
    listed.beat(&beat("w1", 9_000, &mine), at(LATER))?;
    let elsewhere = Heartbeat {
        pool: b"cpu".to_vec(),
        ..beat("w2", 9_000, &mine)
    };
    let (told, own) = listed.beat(&elsewhere, at(LATER))?;
    assert_eq!((told.workers, own), (1, mine));
    Ok(())
}

#[test]
fn a_worker_lives_for_its_time_after_each_heartbeat() -> TestResult {
    let mut listed = settled();
    let mine = names(&["a"]);
    listed.beat(&beat("w1", 5_000, &mine), at(LATER))?;
    listed.beat(&beat("w1", 5_000, &mine), at(LATER + 4_000))?;
    let count = |listed: &mut Listed, when| listed.list(&list(10), at(when)).0.workers;
    assert_eq!(count(&mut listed, LATER + 8_999), 1);
    assert_eq!(count(&mut listed, LATER + 9_000), 0);
    assert_eq!(listed.kept(), (0, 0), "nothing is left of it");
    Ok(())
}

#[test]
fn a_worker_whose_time_is_up_leaves_its_partitions_to_the_others() -> TestResult {
    let mut listed = settled();
    let all = numbered(40);
    listed.beat(&beat("short", 1_000, &all), at(LATER))?;
    let (_, before) = listed.beat(&beat("long", 60_000, &all), at(LATER))?;
    assert!(!before.is_empty() && before.len() < 40, "{}", before.len());
    let (told, after) = listed.beat(&beat("long", 60_000, &all), at(LATER + 1_000))?;
    assert_eq!((told.workers, after), (1, all));
    Ok(())
}

#[test]
fn the_epoch_grows_with_each_change_and_with_nothing_else() -> TestResult {
    let mut listed = settled();
    let mine = names(&["a", "b"]);
    let mut epochs = Vec::new();
    // All in one millisecond.
    for worker in ["w1", "w1", "w2", "w1", "w2"] {
        let (told, _) = listed.beat(&beat(worker, 9_000, &mine), at(LATER))?;
        epochs.push(told.epoch - LATER - 1_000_000);
    }
    assert_eq!(epochs, [0, 0, 1, 1, 1]);
    let epoch = |listed: &mut Listed, when| listed.list(&list(1), at(when)).0.epoch;
    let other = names(&["b"]);
    let (told, _) = listed.beat(&beat("w2", 9_000, &other), at(LATER))?;
    assert_eq!(told.epoch, LATER + 1_000_002, "it names other partitions");
    listed.leave(&leave("nobody"), at(LATER));
    assert_eq!(epoch(&mut listed, LATER), told.epoch);
    listed.leave(&leave("w2"), at(LATER));
    assert_eq!(epoch(&mut listed, LATER), told.epoch + 1);
    // The pool goes with its last worker and does not start again below.
    listed.leave(&leave("w1"), at(LATER));
    let (again, _) = listed.beat(&beat("w1", 9_000, &mine), at(LATER))?;
    assert!(again.epoch > told.epoch + 1, "{again:?}");
    Ok(())
}

#[test]
fn a_worker_that_leaves_gives_its_partitions_up_at_once() -> TestResult {
    let mut listed = settled();
    let all = numbered(40);
    listed.beat(&beat("w1", 60_000, &all), at(LATER))?;
    listed.beat(&beat("w2", 60_000, &all), at(LATER))?;
    listed.leave(&leave("w1"), at(LATER + 1));
    listed.leave(&leave("w1"), at(LATER + 1));
    let (told, own) = listed.beat(&beat("w2", 60_000, &all), at(LATER + 1))?;
    assert_eq!((told.workers, own), (1, all));
    Ok(())
}

/// Until it leads for the longest time it heard of, a node may not know all.
#[test]
fn a_node_that_starts_to_lead_settles_first() -> TestResult {
    let mut listed = Listed::since(LATER);
    let mine = names(&["a"]);
    let settling = |listed: &mut Listed, when| -> Result<bool, ServiceError> {
        let (told, _) = listed.beat(&beat("w1", 5_000, &mine), at(when))?;
        Ok(told.settling)
    };
    assert!(settling(&mut listed, LATER)?);
    assert!(settling(&mut listed, LATER + 4_999)?);
    assert!(!settling(&mut listed, LATER + 5_000)?);
    // One that lives longer may have a like that is still to come.
    listed.beat(&beat("w2", 20_000, &mine), at(LATER + 5_000))?;
    assert!(settling(&mut listed, LATER + 5_000)?);
    assert!(!settling(&mut listed, LATER + 20_000)?);
    // A pool of which it heard nothing: the time of who does not say one.
    let mut empty = Listed::since(LATER);
    assert!(empty.list(&list(1), at(LATER + 29_999)).0.settling);
    assert!(!empty.list(&list(1), at(LATER + 30_000)).0.settling);
    Ok(())
}

/// The next leader hears of them in another order and comes to the same.
#[test]
fn the_same_workers_have_the_same_partitions_on_any_node() -> TestResult {
    let all = numbered(100);
    let own = |order: &[&str]| -> Result<Vec<Vec<Vec<u8>>>, ServiceError> {
        let mut listed = settled();
        for worker in order {
            listed.beat(&beat(worker, 9_000, &all), at(LATER))?;
        }
        ["w1", "w2", "w3"]
            .iter()
            .map(|worker| Ok(listed.beat(&beat(worker, 9_000, &all), at(LATER))?.1))
            .collect()
    };
    let first = own(&["w1", "w2", "w3"])?;
    assert_eq!(first, own(&["w3", "w1", "w2"])?);
    assert_eq!(first.iter().map(Vec::len).sum::<usize>(), 100);
    assert!(first.iter().all(|own| own.len() > 15), "{first:?}");
    Ok(())
}

#[test]
fn a_list_has_who_lives_by_name_and_the_count_of_all() -> TestResult {
    let mut listed = settled();
    let all = numbered(10);
    for worker in ["w3", "w1", "w2"] {
        listed.beat(&beat(worker, 9_000, &all), at(LATER))?;
    }
    let (told, three) = listed.list(&list(10), at(LATER + 2_000));
    assert_eq!(told.workers, 3);
    let who: Vec<_> = three.iter().map(|live| live.worker.clone()).collect();
    assert_eq!(who, names(&["w1", "w2", "w3"]));
    assert!(three.iter().all(|live| live.expires_in_ms == 7_000));
    assert_eq!(three.iter().map(|live| live.assigned).sum::<u64>(), 10);
    let (told, one) = listed.list(&list(1), at(LATER + 2_000));
    assert_eq!((told.workers, one.as_slice()), (3, &three[..1]));
    Ok(())
}

#[test]
fn a_worker_past_the_most_is_refused_and_the_others_go_on() -> TestResult {
    let refused = |result: Result<_, ServiceError>| match result {
        Err(ServiceError::Rejected(text)) => text,
        other => format!("{other:?}"),
    };
    let mut listed = settled();
    let one = names(&["a"]);
    for index in 0..MAX_WORKERS {
        listed.beat(&beat(&format!("w{index}"), 1_000, &one), at(LATER))?;
    }
    let more = beat("more", 1_000, &one);
    assert_eq!(
        refused(listed.beat(&more, at(LATER))),
        "ERR there are 16384 workers, as many as are kept"
    );
    listed.beat(&beat("w7", 60_000, &one), at(LATER + 500))?;
    listed.beat(&more, at(LATER + 1_000))?;
    assert_eq!(listed.kept(), (2, 2), "those of the past made room");

    let mut listed = settled();
    let many = numbered(1_024);
    for index in 0..256 {
        listed.beat(&beat(&format!("w{index}"), 60_000, &many), at(LATER))?;
    }
    assert_eq!(listed.kept(), (256, MAX_NAMED));
    assert_eq!(
        refused(listed.beat(&more, at(LATER))),
        "ERR the workers name 262144 partitions, as many as are kept"
    );
    // One that lives and names fewer makes room for another.
    listed.beat(&beat("w1", 60_000, &many[..1_000]), at(LATER))?;
    listed.beat(&more, at(LATER))?;
    assert_eq!(listed.kept(), (257, MAX_NAMED - 23));
    Ok(())
}
