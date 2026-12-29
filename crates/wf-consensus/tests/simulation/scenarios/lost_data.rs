//! A member that lost its data (ADR-042): it takes no entries from a leader
//! older than a vote another member holds, staged step by step, and on the
//! seeds a long run found it in; and its leader sends it no entries read
//! for a plan it dropped (ADR-044), on the seeds a long run found that in.

use std::time::Duration;

use super::super::TestResult;
use super::super::checks;
use super::super::disk::Appends;
use super::super::world::{Outcome, pass, start, write};
use super::full_disks::written;
use super::reads_and_roles::{leading_after_a_write, served};
use super::{faulty, group, replaced, settle, simulate};

/// Seed 1859's history, staged: the leader is cut off and another member
/// is elected with the third one's vote; the third loses its disk and
/// starts again, the new leader crashes, and the network heals. The old
/// leader still sees itself leading, and only the member that lost its
/// data could acknowledge it. That member takes nothing from it: a vote in
/// a newer term exists, which its lost vote may have been. So no write
/// through the old leader is acknowledged, and once every member is back
/// the group keeps every write.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_cut_off_leader_commits_nothing_with_a_member_that_lost_its_data() -> TestResult {
    let world = simulate(1, async {
        let world = group(1, Appends::Kept).await?;
        if write(&world, 1).await? != Outcome::Acknowledged {
            return Err("the group took no write".into());
        }
        let old = world.try_borrow()?.leading();
        let [old] = old[..] else {
            return Err(format!("{old:?} lead").into());
        };
        let new = replaced(&world, old).await?;
        let members = world.try_borrow()?.members();
        let third = members
            .into_iter()
            .find(|id| *id != old && *id != new)
            .ok_or("no third member")?;
        world.try_borrow_mut()?.wipe(third);
        start(&world, third).await?;
        world.try_borrow_mut()?.crash(new);
        world.try_borrow_mut()?.heal();
        for value in 2..=4 {
            let outcome = write(&world, value).await?;
            if outcome == Outcome::Acknowledged {
                let history = world.try_borrow()?.history.join("\n");
                return Err(format!("m{old} committed write {value}\n{history}").into());
            }
        }
        settle(&world).await?;
        Ok(world.into_inner())
    })?;
    let history = world.history.join("\n");
    checks::hold(&world).map_err(|broken| format!("{broken}\n{history}"))?;
    Ok(())
}

/// Seed 1426's history of disks that fill up, staged: writes are committed
/// by the leader and one follower while the third is behind; that follower
/// loses its disk, gets the leader's snapshot back but none of the entries
/// after it, and the leader stops. Only the leader's disk holds those
/// entries then. The member that lost its data is ahead of the third, whose
/// vote and its own would make a majority: it must not stand for election,
/// as it must not vote, until it caught up. Once the leader is back every
/// write is there.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_member_that_lost_its_data_does_not_lead_before_it_caught_up() -> TestResult {
    let world = simulate(1, async {
        let world = group(1, Appends::Kept).await?;
        let leader = leading_after_a_write(&world).await?;
        let mut others = (1..=3).filter(|id| *id != leader);
        let (lost, behind) = (
            others.next().ok_or("no follower")?,
            others.next().ok_or("no second follower")?,
        );
        world.try_borrow_mut()?.crash(behind);
        // The last of them come after the leader's newest snapshot.
        for values in [2..=50, 51..=55] {
            pass(&world, Duration::from_secs(1)).await?;
            written(&world, values, Outcome::Acknowledged).await?;
        }
        world.try_borrow_mut()?.wipe(lost);
        // Room for a snapshot, and none for an entry beside it.
        let snapshot = world.try_borrow()?.space(leader)?.newest();
        world.try_borrow()?.space(lost)?.fill(snapshot);
        world.try_borrow()?.space(behind)?.fill(0);
        start(&world, lost).await?;
        start(&world, behind).await?;
        pass(&world, Duration::from_secs(5)).await?;
        let machines = world.try_borrow()?.machines();
        let back = machines.iter().find(|(id, _)| *id == lost);
        let back = back.map_or(0, |(_, writes)| writes.len());
        assert!((1..55).contains(&back), "m{lost} got {back} of 55 back");
        world.try_borrow_mut()?.crash(leader);
        world.try_borrow()?.space(lost)?.clear();
        pass(&world, Duration::from_secs(10)).await?;
        let leading = world.try_borrow()?.leading();
        let history = world.try_borrow()?.history.join("\n");
        assert!(leading.is_empty(), "{leading:?} lead\n{history}");
        world.try_borrow()?.space(behind)?.clear();
        settle(&world).await?;
        Ok(world.into_inner())
    })?;
    let history = world.history.join("\n");
    checks::hold(&world).map_err(|broken| format!("{broken}\n{history}"))?;
    Ok(())
}

/// The seeds a long run found it in (ADR-041, step 4). In seed 1859 m1,
/// cut off while m3 was elected in term 3 with m2's vote, came back after
/// m2 was wiped and committed writes with m2's acknowledgments that m3's
/// log, newer, would replace; seed 2991 broke the same way.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn the_seeds_a_long_run_found_it_in_keep_every_write() -> TestResult {
    for seed in [1859, 2991] {
        let world = simulate(seed, faulty(seed, Appends::Kept))?;
        let history = world.history.join("\n");
        checks::hold(&world).map_err(|broken| format!("seed {seed}: {broken}\n{history}"))?;
        assert!(history.contains("wiped"), "seed {seed}:\n{history}");
    }
    Ok(())
}

/// The seeds a long run found a stale read of the leader's log in (ADR-041,
/// step 7; ADR-044). A member's log went back once it had lost its data, and
/// the leader dropped the plan that replicated to it; a stream of that plan,
/// with entries left to send, read on from a log a purge had cut meanwhile,
/// and its request skipped entries (seed 1029 of Served: `prev_log_id
/// (T1-N1.25)` before an entry at index 28), which `OpenRaft` 0.10.1 asserts
/// never happens.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn the_seeds_a_long_run_found_a_stale_read_of_the_log_in_hold() -> TestResult {
    for seed in [1449, 1657, 1811, 2165, 2321, 2351, 2722, 2756] {
        let world = simulate(seed, faulty(seed, Appends::Kept))?;
        let history = world.history.join("\n");
        checks::hold(&world)
            .map_err(|broken| format!("Faults, seed {seed}: {broken}\n{history}"))?;
    }
    for seed in [1029, 1335, 2291, 2444, 2971] {
        let world = simulate(seed, served(seed))?;
        let history = world.history.join("\n");
        checks::hold(&world)
            .map_err(|broken| format!("Served, seed {seed}: {broken}\n{history}"))?;
    }
    Ok(())
}
