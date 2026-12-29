//! The scenarios (ADR-041): a group without faults; one seed run twice;
//! seeds whose schedules cut members off, crash them and wipe one's disk at
//! a time while a client writes; and disks that lose what they acknowledged,
//! which the checks must catch. Step 3's are a child's.

mod founded;
mod full_disks;
mod long_runs;
mod lost_data;
mod reads_and_roles;
mod voters;

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use tokio::runtime::Builder;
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
/// The group time after which a scenario still running has hung: ten times
/// the longest one's.
const HUNG: Duration = Duration::from_secs(600);

/// Runs `scenario` on a current-thread runtime whose clock is paused and
/// whose own random choices `seed` draws; fails it with its seed if it
/// runs for [`HUNG`].
fn simulate<T>(seed: u64, scenario: impl Future<Output = TestResult<T>>) -> TestResult<T> {
    let mut runtime = Builder::new_current_thread();
    runtime.enable_time().start_paused(true);
    seed_tokio(&mut runtime, seed);
    runtime.build()?.block_on(async {
        match tokio::time::timeout(HUNG, scenario).await {
            Ok(ran) => ran,
            Err(_) => Err(format!("seed {seed} still ran after {HUNG:?} of group time").into()),
        }
    })
}

/// Draws Tokio's own random choices from `seed`. A watch channel parks
/// each task that waits on it in one of eight slots Tokio picks at random,
/// and wakes the slots in turn; `OpenRaft`'s replication streams all wait
/// on one, so an unseeded runtime wakes them, and so sends what they send,
/// in an order no seed repeats. Tokio takes a seed only when built with
/// `--cfg tokio_unstable`, which `scripts/simulate.sh` builds the
/// simulation with, on its own; elsewhere the scenarios are ignored.
#[cfg(tokio_unstable)]
fn seed_tokio(runtime: &mut Builder, seed: u64) {
    runtime.rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_le_bytes()));
}

/// Tokio built without `--cfg tokio_unstable` takes no seed.
#[cfg(not(tokio_unstable))]
const fn seed_tokio(_: &mut Builder, _: u64) {}

/// Whether Tokio takes a seed in this build.
#[cfg(tokio_unstable)]
const SEEDED: bool = true;
/// Whether Tokio takes a seed in this build.
#[cfg(not(tokio_unstable))]
const SEEDED: bool = false;

/// A scenario that never ends fails with its seed once it ran for [`HUNG`]
/// of group time, so a long run goes on to its next seed.
#[test]
fn a_scenario_that_never_ends_fails_with_its_seed() -> TestResult {
    let Err(hung) = simulate(5, std::future::pending::<TestResult>()) else {
        return Err("a scenario that never ends ended".into());
    };
    assert!(hung.to_string().starts_with("seed 5 "), "{hung}");
    Ok(())
}

/// `scripts/simulate.sh` names itself in `WF_SIMULATION_SCRIPT`. A build it
/// started without the flag (`CARGO_ENCODED_RUSTFLAGS` overrides
/// `RUSTFLAGS`) would ignore every scenario and pass; it fails here.
#[test]
fn a_run_of_the_simulation_script_seeds_tokio() {
    let scripted = std::env::var_os("WF_SIMULATION_SCRIPT").is_some();
    assert!(
        SEEDED || !scripted,
        "scripts/simulate.sh built the simulation without --cfg tokio_unstable, \
         so every scenario was ignored"
    );
}

/// Starts every member of a fresh group of three on disks that keep
/// `appends` so.
async fn group(seed: u64, appends: Appends) -> TestResult<RefCell<World>> {
    group_of(seed, (3, 0), appends).await
}

/// Starts every member of a fresh group of `voters` and then `replicas`.
async fn group_of(seed: u64, members: (u64, u64), appends: Appends) -> TestResult<RefCell<World>> {
    let world = RefCell::new(World::new(seed, members, appends));
    let members = world.try_borrow()?.members();
    for id in members {
        start(&world, id).await?;
    }
    pass(&world, Duration::from_secs(3)).await?;
    Ok(world)
}

/// How long a staged scenario waits for another member to lead.
const ELECTED_WITHIN: Duration = Duration::from_secs(10);

/// Cuts the leader `old` off and waits, 100 ms at a time, until another
/// member leads: that member. `old` still sees itself leading.
async fn replaced(world: &RefCell<World>, old: u64) -> TestResult<u64> {
    world.try_borrow_mut()?.isolate(old);
    let until = Instant::now() + ELECTED_WITHIN;
    loop {
        pass(world, Duration::from_millis(100)).await?;
        let leading = world.try_borrow()?.leading();
        if let Some(new) = leading.into_iter().find(|id| *id != old) {
            return Ok(new);
        }
        if Instant::now() >= until {
            return Err("no other member was elected".into());
        }
    }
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
/// other member runs and may vote, and the voters left are a majority), or a
/// member cut off.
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
        4 if world.running(id) && pending.down.is_empty() && world.may_wipe(id) => {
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

/// A voter of two never loses its disk: the voter left could elect no
/// leader for it to catch up from (ADR-019), a loss Raft does not promise
/// to survive. A replica may. Long runs wiped one of two voters (seeds
/// 2142, 2915 and 2979, ADR-041 step 5).
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_voter_of_two_never_loses_its_disk() -> TestResult {
    simulate(1, async {
        let world = group_of(1, (2, 1), Appends::Kept).await?;
        let world = world.try_borrow()?;
        let history = world.history.join("\n");
        assert!(!world.may_wipe(1) && !world.may_wipe(2), "{history}");
        assert!(world.may_wipe(3), "{history}");
        Ok(())
    })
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
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_group_elects_a_leader_and_every_member_applies_its_writes() -> TestResult {
    let world = simulate(1, async {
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

/// A member down while the others take snapshots and drop their logs
/// behind them comes back to a log that no longer reaches its own: it
/// installs a snapshot, and its machine then holds what the others hold.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_member_that_fell_behind_installs_a_snapshot_and_holds_what_the_others_hold() -> TestResult {
    let world = simulate(1, async {
        let world = group(1, Appends::Kept).await?;
        world.try_borrow_mut()?.crash(3);
        for value in 1..=50 {
            let outcome = write(&world, value).await?;
            assert_eq!(outcome, Outcome::Acknowledged, "write {value}");
        }
        pass(&world, Duration::from_secs(2)).await?;
        start(&world, 3).await?;
        pass(&world, Duration::from_secs(5)).await?;
        let installed = world.try_borrow()?.installs(3);
        let history = world.try_borrow()?.history.join("\n");
        assert!(installed > 0, "m3 installed no snapshot\n{history}");
        settle(&world).await?;
        Ok(world.into_inner())
    })?;
    checks::hold(&world).map_err(|broken| format!("{broken}\n{}", world.history.join("\n")))?;
    assert_eq!(world.acknowledged, (1..=50).collect::<Vec<u64>>());
    Ok(())
}

#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn the_same_seed_runs_the_same_history() -> TestResult {
    let first = simulate(7, faulty(7, Appends::Kept))?;
    let again = simulate(7, faulty(7, Appends::Kept))?;
    let other = simulate(9, faulty(9, Appends::Kept))?;
    assert!(first.history.len() > 100, "{}", first.history.join("\n"));
    assert_eq!(first.history, again.history);
    assert_ne!(first.history, other.history);
    Ok(())
}

#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn acknowledged_writes_outlive_cuts_crashes_and_a_wiped_member() -> TestResult {
    let mut failed = Vec::new();
    for seed in SEEDS {
        let world = simulate(seed, faulty(seed, Appends::Kept))?;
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

/// `OpenRaft`'s leader id is a term and a member (`leader_id_adv`, its
/// default, which the group takes): a member may lead a term after another
/// led it, and the group still keeps every write. Seeds 2053 and 2533 elect
/// m1 and then another member in term 2. A long run found it in seed 1043
/// (ADR-041, step 4), whose history `OpenRaft` 0.10.2 moved (ADR-044), and
/// what the leader asks the others moved the next ones' (ADR-060). It
/// takes a second member winning a vote of the same term before the first
/// one's entries reach anyone, an order of deliveries the world cannot
/// stage, so the test holds seeds that show it: every check holds on each,
/// and one of them at least elects two members in one term.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn two_members_may_lead_one_term_and_the_group_keeps_its_writes() -> TestResult {
    let mut elected = Vec::new();
    for (seed, first, second) in [(2053, "m1", "m2"), (2533, "m1", "m3")] {
        let world = simulate(seed, faulty(seed, Appends::Kept))?;
        let history = world.history.join("\n");
        checks::hold(&world).map_err(|broken| format!("seed {seed}: {broken}\n{history}"))?;
        let both = [first, second].iter().all(|member| {
            let led = format!("{member} leads term 2");
            world.history.iter().any(|line| line.ends_with(&led))
        });
        elected.push((seed, both));
    }
    assert!(
        elected.iter().any(|(_, both)| *both),
        "no seed elected two members in term 2: {elected:?}"
    );
    Ok(())
}

/// A scenario that stops before its world can be checked keeps the history
/// it ran, which a long run prints.
#[test]
fn a_scenario_that_stops_keeps_its_history() {
    let stopped = simulate(5, async {
        let _world = group(5, Appends::Kept).await?;
        Err::<(), _>("stopped on purpose".into())
    });
    assert!(stopped.is_err());
    let notes = World::notes();
    assert!(
        notes.iter().any(|note| note.contains("m1 starts")),
        "{notes:?}"
    );
}

#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn the_checks_catch_disks_that_lose_what_they_acknowledged() -> TestResult {
    let world = simulate(1, faulty(1, Appends::Lost))?;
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
