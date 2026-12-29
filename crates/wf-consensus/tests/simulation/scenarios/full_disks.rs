//! Disks that fill up (ADR-060): a member takes entries only while its next
//! snapshot still has room, so its disk never overruns and it never stops;
//! its group goes on without it, and it catches up once there is room. While
//! most members have none, nothing commits, and the leader's node knows. A
//! leader that stays without room hands on to a member that has some.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::time::Duration;

use tokio::time::Instant;

use super::super::TestResult;
use super::super::checks;
use super::super::disk::Appends;
use super::super::space::Space;
use super::super::world::{Outcome, World, pass, write};
use super::reads_and_roles::leading_after_a_write;
use super::{SEEDS, client, faults, group, settle, simulate};

/// The bytes a write takes of a simulated disk's log.
const ENTRY: u64 = 41;

/// A group of three, the member that leads it and those that follow.
async fn led(seed: u64) -> TestResult<(RefCell<World>, u64, [u64; 2])> {
    let world = group(seed, Appends::Kept).await?;
    let leader = leading_after_a_write(&world).await?;
    let mut followers = (1..=3).filter(|id| *id != leader);
    let followers = [
        followers.next().ok_or("no follower")?,
        followers.next().ok_or("no second follower")?,
    ];
    Ok((world, leader, followers))
}

/// Writes `values`, each of which must come to `outcome`.
pub(super) async fn written(
    world: &RefCell<World>,
    values: std::ops::RangeInclusive<u64>,
    outcome: Outcome,
) -> TestResult {
    for value in values {
        let came = write(world, value).await?;
        let history = world.try_borrow()?.history.join("\n");
        assert_eq!(came, outcome, "write {value}\n{history}");
    }
    Ok(())
}

/// The writes member `id`'s machine holds.
fn applied(world: &RefCell<World>, id: u64) -> TestResult<usize> {
    let machines = world.try_borrow()?.machines();
    let held = machines.into_iter().find(|(member, _)| *member == id);
    Ok(held.map(|(_, writes)| writes.len()).ok_or("not running")?)
}

/// Whether no disk of `world` was ever written past its end, and all else
/// holds.
pub(super) fn fitted(world: &World) -> Result<(), String> {
    for id in world.members() {
        let space = world.space(id).map_err(|error| error.to_string())?;
        if space.overrun() > 0 {
            return Err(format!("m{id}'s disk overran"));
        }
    }
    checks::hold(world)
}

/// Settles `world` and checks what holds then.
async fn settled(world: RefCell<World>) -> TestResult {
    settle(&world).await?;
    let world = world.into_inner();
    let history = world.history.join("\n");
    fitted(&world).map_err(|broken| format!("{broken}\n{history}").into())
}

/// Fills one disk after another, up to `seed`'s draws, each for a while,
/// until `done`; several may be full at once.
async fn fills(world: &RefCell<World>, done: &Cell<bool>) -> TestResult {
    let mut full: BTreeMap<u64, Instant> = BTreeMap::new();
    while !done.get() {
        let now = Instant::now();
        let gap = {
            let mut world = world.try_borrow_mut()?;
            for id in full.extract_if(.., |_, until| *until <= now) {
                world.space(id.0)?.clear();
                world.note(&format!("m{}'s disk has room again", id.0));
            }
            let members = world.members();
            let index = world.draws.index(members.len());
            let id = *members.get(index).ok_or("no members")?;
            let (left, time) = (world.draws.within(0..3_000), world.draws.within(500..5_000));
            world.space(id)?.fill(left);
            full.insert(id, now + Duration::from_millis(time));
            world.note(&format!("m{id}'s disk has {left} bytes left for {time} ms"));
            world.draws.within(300..2_500)
        };
        pass(world, Duration::from_millis(gap)).await?;
    }
    let world = world.try_borrow()?;
    world.members().into_iter().try_for_each(|id| {
        world.space(id)?.clear();
        Ok(())
    })
}

/// A group of three under the faults `seed` draws whose disks fill up one
/// after another while a client writes, settled.
pub(super) async fn filled(seed: u64) -> TestResult<World> {
    let world = group(seed, Appends::Kept).await?;
    let done = Cell::new(false);
    let (written, faulted, filled) = futures_util::future::join3(
        client(&world, &done),
        faults(&world, &done),
        fills(&world, &done),
    )
    .await;
    written?;
    faulted?;
    filled?;
    settle(&world).await?;
    Ok(world.into_inner())
}

#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn disks_that_fill_up_under_faults_lose_nothing_and_never_overrun() -> TestResult {
    let mut refused = 0;
    for seed in SEEDS {
        let world = simulate(seed, filled(seed))?;
        let history = world.history.join("\n");
        fitted(&world).map_err(|broken| format!("seed {seed}: {broken}\n{history}"))?;
        assert!(world.acknowledged.len() >= 20, "seed {seed}\n{history}");
        refused += world
            .history
            .iter()
            .filter(|line| line.contains("no room on"))
            .count();
    }
    assert!(refused > 0, "no seed filled most of the disks");
    Ok(())
}

/// The seeds a long run found it in. In seed 1203 a member wrote its own
/// snapshot while its leader sent it one: either fitted, the two did not. In
/// 1393 and 1426 entries took more of the disk than was counted for them, as
/// the log writes a few bytes around each. The member that found no room
/// stopped. Seed 1426 went on to lose writes as well: a member that had lost
/// its data led (ADR-061; `lost_data` has it staged).
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn the_seeds_a_long_run_found_an_overrun_disk_in_hold() -> TestResult {
    for seed in [1203, 1393, 1426] {
        let world = simulate(seed, filled(seed))?;
        let history = world.history.join("\n");
        fitted(&world).map_err(|broken| format!("seed {seed}: {broken}\n{history}"))?;
    }
    Ok(())
}

#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_member_whose_disk_fills_up_waits_and_its_group_goes_on() -> TestResult {
    simulate(1, async {
        let (world, _, [small, other]) = led(1).await?;
        let space = world.try_borrow()?.space(small)?;
        written(&world, 2..=20, Outcome::Acknowledged).await?;
        space.fill(700);
        written(&world, 21..=150, Outcome::Acknowledged).await?;
        pass(&world, Duration::from_secs(2)).await?;
        let history = world.try_borrow()?.history.join("\n");
        assert_eq!(space.overrun(), 0, "{history}");
        let (behind, whole) = (applied(&world, small)?, applied(&world, other)?);
        assert_eq!(whole, 150, "{history}");
        assert!((20..150).contains(&behind), "{behind}\n{history}");
        // Room again: it catches up without a restart.
        space.clear();
        pass(&world, Duration::from_secs(5)).await?;
        assert_eq!(applied(&world, small)?, 150);
        settled(world).await
    })
}

#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_leader_knows_when_most_members_have_no_room() -> TestResult {
    simulate(1, async {
        let (world, leader, followers) = led(1).await?;
        written(&world, 2..=5, Outcome::Acknowledged).await?;
        let known = || -> TestResult<Option<u8>> {
            let common = world.try_borrow()?.space(leader)?.common();
            Ok(common.map(|common| common.level))
        };
        assert_eq!(known()?, Some(0));
        let [first, second] = followers;
        let filled = [first, second].map(|id| {
            world
                .try_borrow()
                .map_err(|error| error.to_string())
                .and_then(|world| world.space(id).map_err(|error| error.to_string()))
        });
        let [first, second] = filled;
        let (first, second) = (first?, second?);
        first.fill(0);
        pass(&world, Duration::from_secs(1)).await?;
        assert_eq!(known()?, Some(0), "one of three");
        second.fill(0);
        // The leader does not know yet: what it proposes waits for one of
        // them, and nothing breaks.
        written(&world, 6..=6, Outcome::Unknown).await?;
        assert_eq!(known()?, Some(5), "two of three");
        written(&world, 7..=7, Outcome::NoRoom).await?;
        assert_eq!((first.overrun(), second.overrun()), (0, 0));
        first.clear();
        pass(&world, Duration::from_secs(2)).await?;
        assert_eq!(known()?, Some(0));
        assert_eq!(applied(&world, leader)?, 6, "it was committed since");
        written(&world, 8..=10, Outcome::Acknowledged).await?;
        second.clear();
        settled(world).await
    })
}

#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_leader_that_stays_without_room_hands_on_to_a_member_that_has_some() -> TestResult {
    simulate(1, async {
        let (world, leader, [small, roomy]) = led(1).await?;
        written(&world, 2..=5, Outcome::Acknowledged).await?;
        let space = |id| -> TestResult<Space> { world.try_borrow()?.space(id) };
        let leading = || -> TestResult<Vec<u64>> { Ok(world.try_borrow()?.leading()) };
        // One of the others has less than all it needs: it is no better.
        space(small)?.fill(800);
        space(leader)?.fill(0);
        written(&world, 6..=6, Outcome::NoRoom).await?;
        pass(&world, Duration::from_secs(5)).await?;
        assert_eq!(leading()?, [leader], "its room may come back");
        pass(&world, Duration::from_secs(10)).await?;
        let history = world.try_borrow()?.history.join("\n");
        assert_eq!(leading()?, [roomy], "{history}");
        written(&world, 7..=12, Outcome::Acknowledged).await?;
        assert_eq!(space(leader)?.overrun(), 0);
        // With nobody better off, the one that leads goes on.
        space(roomy)?.fill(800);
        pass(&world, Duration::from_secs(30)).await?;
        assert_eq!(leading()?, [roomy]);
        for id in 1..=3 {
            space(id)?.clear();
        }
        settled(world).await
    })
}

#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_member_short_of_disk_lets_its_log_go_before_its_entries_are_due() -> TestResult {
    simulate(1, async {
        let (world, leader, [follower, _]) = led(1).await?;
        written(&world, 2..=24, Outcome::Acknowledged).await?;
        pass(&world, Duration::from_secs(1)).await?;
        for id in [leader, follower] {
            let space = world.try_borrow()?.space(id)?;
            let kept = space.logged();
            assert!(kept > ENTRY * 4, "m{id} keeps {kept} bytes of its log");
            space.fill(900);
        }
        pass(&world, Duration::from_secs(15)).await?;
        for id in [leader, follower] {
            let kept = world.try_borrow()?.space(id)?.logged();
            let history = world.try_borrow()?.history.join("\n");
            assert!(kept <= ENTRY, "m{id} keeps {kept} bytes\n{history}");
        }
        for id in [leader, follower] {
            world.try_borrow()?.space(id)?.clear();
        }
        settled(world).await
    })
}
