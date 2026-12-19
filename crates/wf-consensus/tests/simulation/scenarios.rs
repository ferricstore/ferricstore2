//! The scenarios (ADR-041): a group without faults; one seed run twice;
//! seeds whose schedules cut members off, crash them and wipe one's disk at
//! a time while a client writes; and disks that lose what they acknowledged,
//! which the checks must catch.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use tokio::time::Instant;

use super::TestResult;
use super::checks;
use super::disk::Appends;
use super::world::{Outcome, World, pass, start, write};

/// How long a group gets to settle after its faults.
const SETTLE: Duration = Duration::from_secs(10);
/// How long the faults go on.
const FAULTS_FOR: Duration = Duration::from_secs(20);
/// The seeds every run of the gate tries.
const SEEDS: [u64; 12] = [1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 233];

/// Runs `scenario` on a current-thread runtime whose clock is paused.
fn simulate<T>(scenario: impl Future<Output = TestResult<T>>) -> TestResult<T> {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()?
        .block_on(scenario)
}

/// Starts every member of a fresh group of three on disks that keep
/// `appends` so.
async fn group(seed: u64, appends: Appends) -> TestResult<RefCell<World>> {
    let world = RefCell::new(World::new(seed, 3, appends));
    let members = world.try_borrow()?.members();
    for id in members {
        start(&world, id).await?;
    }
    pass(&world, Duration::from_secs(3)).await?;
    Ok(world)
}

/// Heals the network and starts every member that is down; once the group
/// settled, restarts every member, so each machine applies the whole log
/// again, and lets it settle once more.
async fn settle(world: &RefCell<World>) -> TestResult {
    world.try_borrow_mut()?.heal();
    let members = world.try_borrow()?.members();
    for id in &members {
        let running = world.try_borrow()?.running(*id);
        if !running {
            start(world, *id).await?;
        }
    }
    pass(world, SETTLE).await?;
    for id in &members {
        world.try_borrow_mut()?.crash(*id);
    }
    for id in &members {
        start(world, *id).await?;
    }
    pass(world, SETTLE).await
}

/// Writes one value after another until `done`.
async fn client(world: &RefCell<World>, done: &Cell<bool>) -> TestResult {
    let mut value = 0_u64;
    while !done.get() {
        value = value.saturating_add(1);
        write(world, value).await?;
        let gap = world.try_borrow_mut()?.draws.within(10..100);
        pass(world, Duration::from_millis(gap)).await?;
    }
    Ok(())
}

/// When members come back and the network heals.
#[derive(Default)]
struct Pending {
    down: BTreeMap<u64, Instant>,
    heals: Option<Instant>,
}

/// Draws one fault, if any, and does it: a crash, a wiped disk (while every
/// other member runs and may vote), or a member cut off.
fn fault(world: &RefCell<World>, pending: &mut Pending) -> TestResult {
    let mut world = world.try_borrow_mut()?;
    let members = world.members();
    let index = world.draws.index(members.len());
    let id = members.get(index).copied().ok_or("no members")?;
    let kind = world.draws.within(0..10);
    let away = Duration::from_millis(world.draws.within(100..3_000));
    let now = Instant::now();
    let until = now.checked_add(away).unwrap_or(now);
    match kind {
        0..=3 if world.running(id) => {
            world.crash(id);
            pending.down.insert(id, until);
        }
        4 if world.running(id) && pending.down.is_empty() && world.others_vote(id) => {
            world.wipe(id);
            pending.down.insert(id, until);
        }
        5..=7 if pending.heals.is_none() => {
            world.isolate(id);
            pending.heals = Some(until);
        }
        _ => {}
    }
    Ok(())
}

/// Faults for [`FAULTS_FOR`], then `done`.
async fn faults(world: &RefCell<World>, done: &Cell<bool>) -> TestResult {
    let now = Instant::now();
    let until = now.checked_add(FAULTS_FOR).unwrap_or(now);
    let mut pending = Pending::default();
    while Instant::now() < until {
        let now = Instant::now();
        let back: Vec<u64> = pending
            .down
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(id, _)| *id)
            .collect();
        for id in back {
            pending.down.remove(&id);
            start(world, id).await?;
        }
        if pending.heals.is_some_and(|at| at <= now) {
            pending.heals = None;
            world.try_borrow_mut()?.heal();
        }
        fault(world, &mut pending)?;
        let gap = world.try_borrow_mut()?.draws.within(200..1_500);
        pass(world, Duration::from_millis(gap)).await?;
    }
    done.set(true);
    Ok(())
}

/// A group of three under the faults `seed` draws while a client writes,
/// settled.
async fn faulty(seed: u64, appends: Appends) -> TestResult<World> {
    let world = group(seed, appends).await?;
    let done = Cell::new(false);
    let (written, faulted) =
        futures_util::future::join(client(&world, &done), faults(&world, &done)).await;
    written?;
    faulted?;
    settle(&world).await?;
    Ok(world.into_inner())
}

#[test]
fn a_group_elects_a_leader_and_every_member_applies_its_writes() -> TestResult {
    let world = simulate(async {
        let world = group(1, Appends::Kept).await?;
        for value in 1..=20 {
            let outcome = write(&world, value).await?;
            assert_eq!(outcome, Outcome::Acknowledged, "write {value}");
        }
        settle(&world).await?;
        Ok(world.into_inner())
    })?;
    checks::hold(&world).map_err(|broken| format!("{broken}\n{}", world.history.join("\n")))?;
    assert_eq!(world.acknowledged, (1..=20).collect::<Vec<u64>>());
    Ok(())
}

#[test]
fn the_same_seed_runs_the_same_history() -> TestResult {
    let first = simulate(faulty(7, Appends::Kept))?;
    let again = simulate(faulty(7, Appends::Kept))?;
    let other = simulate(faulty(9, Appends::Kept))?;
    assert!(first.history.len() > 100, "{}", first.history.join("\n"));
    assert_eq!(first.history, again.history);
    assert_ne!(first.history, other.history);
    Ok(())
}

#[test]
fn acknowledged_writes_outlive_cuts_crashes_and_a_wiped_member() -> TestResult {
    let mut failed = Vec::new();
    for seed in SEEDS {
        let world = simulate(faulty(seed, Appends::Kept))?;
        let faults = world
            .history
            .iter()
            .filter(|line| {
                line.contains("crashed") || line.contains("wiped") || line.contains("cut off")
            })
            .count();
        let kept = checks::hold(&world).and_then(|()| {
            if world.acknowledged.len() < 20 || faults < 5 {
                return Err(format!(
                    "too little happened: {} writes acknowledged, {faults} faults",
                    world.acknowledged.len()
                ));
            }
            Ok(())
        });
        if let Err(broken) = kept {
            failed.push(format!(
                "seed {seed}: {broken}\n{}",
                world.history.join("\n")
            ));
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n\n"));
    Ok(())
}

#[test]
fn the_checks_catch_disks_that_lose_what_they_acknowledged() -> TestResult {
    let world = simulate(faulty(1, Appends::Lost))?;
    let Err(broken) = checks::hold(&world) else {
        let history = world.history.join("\n");
        return Err(format!("the checks found nothing wrong\n{history}").into());
    };
    assert!(
        broken.contains("acknowledged write") && broken.contains("was lost"),
        "{broken}"
    );
    Ok(())
}
