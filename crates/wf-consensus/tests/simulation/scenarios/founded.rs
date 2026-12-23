//! A group founded with what a lone node held (ADR-052): one member starts
//! with the data as its first entry, the others empty. Every member ends with
//! the data and what was written since, whatever crashes; and no member ever
//! holds the data with another group's writes on top.

use std::cell::{Cell, RefCell};
use std::time::Duration;

use super::super::TestResult;
use super::super::checks;
use super::super::disk::Appends;
use super::super::world::{Outcome, World, pass, start, write};
use super::{SEEDS, client, faults, settle, simulate};

/// The writes the founder's data holds: none that a client here writes.
const DATA: std::ops::RangeInclusive<u64> = 1_000_001..=1_000_040;

fn data() -> Vec<u64> {
    DATA.collect()
}

fn whole(world: &World) -> Result<(), String> {
    checks::hold(world)?;
    let machines = world.machines();
    if machines.len() < 3 {
        return Err(format!("{} members run", machines.len()));
    }
    for (id, writes) in machines {
        if !values(&writes).starts_with(&data()) {
            return Err(format!("m{id} does not start with the data"));
        }
    }
    Ok(())
}

/// A group of three founded by the member `seed` draws, started in the order
/// it draws, under faults while a client writes.
pub(super) async fn founded(seed: u64) -> TestResult<World> {
    let world = RefCell::new(World::new(seed, (3, 0), Appends::Kept));
    let founder = 1 + seed % 3;
    world.try_borrow_mut()?.found(founder, &data())?;
    let mut waiting = world.try_borrow()?.members();
    while !waiting.is_empty() {
        let at = world.try_borrow_mut()?.draws.index(waiting.len());
        start(&world, waiting.swap_remove(at)).await?;
        let gap = world.try_borrow_mut()?.draws.within(1..1_500);
        pass(&world, Duration::from_millis(gap)).await?;
    }
    pass(&world, Duration::from_secs(3)).await?;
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
fn a_founded_group_keeps_its_data_and_every_write_since() -> TestResult {
    let mut failed = Vec::new();
    for seed in SEEDS {
        let world = simulate(seed, founded(seed))?;
        let kept = whole(&world).and_then(|()| {
            let written = world.acknowledged.len().saturating_sub(data().len());
            if written < 20 {
                return Err(format!(
                    "too little happened: {written} writes acknowledged"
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

/// The founder crashes before anyone else is up, and again as they come: the
/// data is its own until they hold it too.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_founder_that_crashes_founds_the_group_all_the_same() -> TestResult {
    for seed in SEEDS {
        let world = simulate(seed, async {
            let world = RefCell::new(World::new(seed, (3, 0), Appends::Kept));
            world.try_borrow_mut()?.found(2, &data())?;
            start(&world, 2).await?;
            pass(&world, Duration::from_secs(1)).await?;
            world.try_borrow_mut()?.crash(2);
            start(&world, 2).await?;
            start(&world, 1).await?;
            start(&world, 3).await?;
            let moment = world.try_borrow_mut()?.draws.within(1..1_500);
            pass(&world, Duration::from_millis(moment)).await?;
            world.try_borrow_mut()?.crash(2);
            pass(&world, Duration::from_millis(moment)).await?;
            start(&world, 2).await?;
            pass(&world, Duration::from_secs(5)).await?;
            assert_eq!(write(&world, 1).await?, Outcome::Acknowledged);
            settle(&world).await?;
            Ok(world.into_inner())
        })?;
        whole(&world)
            .map_err(|broken| format!("seed {seed}: {broken}\n{}", world.history.join("\n")))?;
    }
    Ok(())
}

/// The founder ran on an empty directory before it was given its data, and
/// told the lowest member then that it holds nothing. That member, still
/// waiting for the third, does not form a group on that old answer.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn an_answer_from_before_the_data_forms_no_group() -> TestResult {
    for seed in SEEDS {
        let world = simulate(seed, async {
            let world = RefCell::new(World::new(seed, (3, 0), Appends::Kept));
            start(&world, 1).await?;
            start(&world, 3).await?;
            pass(&world, Duration::from_secs(2)).await?;
            world.try_borrow_mut()?.crash(3);
            world.try_borrow_mut()?.found(3, &data())?;
            start(&world, 2).await?;
            // The founder starts once it has written its data.
            pass(&world, Duration::from_secs(3)).await?;
            start(&world, 3).await?;
            pass(&world, Duration::from_secs(5)).await?;
            assert_eq!(write(&world, 1).await?, Outcome::Acknowledged);
            settle(&world).await?;
            Ok(world.into_inner())
        })?;
        whole(&world)
            .map_err(|broken| format!("seed {seed}: {broken}\n{}", world.history.join("\n")))?;
    }
    Ok(())
}

/// The writes a machine holds.
fn values(writes: &[Vec<u8>]) -> Vec<u64> {
    writes
        .iter()
        .filter_map(|write| Some(u64::from_be_bytes(write.as_slice().try_into().ok()?)))
        .collect()
}

/// A group that lost `founder` holds writes when it starts again with data,
/// as if to found one.
async fn two_groups(seed: u64, founder: u64) -> TestResult<World> {
    let world = super::group(seed, Appends::Kept).await?;
    world.try_borrow_mut()?.crash(founder);
    pass(&world, Duration::from_secs(3)).await?;
    for value in 1..=3 {
        assert_eq!(write(&world, value).await?, Outcome::Acknowledged);
    }
    world.try_borrow_mut()?.found(founder, &data())?;
    start(&world, founder).await?;
    pass(&world, Duration::from_secs(10)).await?;
    assert_eq!(write(&world, 4).await?, Outcome::Acknowledged);
    pass(&world, Duration::from_secs(3)).await?;
    Ok(world.into_inner())
}

/// The others formed a group of their own, and hold writes, by the time the
/// founder starts: neither takes the other's. The founder keeps its data as it
/// is and the group its writes.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_founder_takes_nothing_from_a_group_formed_without_it() -> TestResult {
    for (seed, founder) in SEEDS
        .into_iter()
        .flat_map(|seed| (1..=3).map(move |id| (seed, id)))
    {
        let world = simulate(seed, two_groups(seed, founder))?;
        let history = world.history.join("\n");
        for (id, writes) in world.machines() {
            let expected = if id == founder {
                data()
            } else {
                (1..=4).collect()
            };
            assert_eq!(values(&writes), expected, "seed {seed}: m{id}\n{history}");
        }
        let panics = World::panics();
        assert!(panics.is_empty(), "seed {seed}: {panics:?}\n{history}");
    }
    Ok(())
}
