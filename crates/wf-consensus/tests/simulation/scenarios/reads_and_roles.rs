//! Step 3's scenarios (ADR-041): reads, role changes and hand-overs, whose
//! waits run on the group's clock; and seeds whose schedules add them to
//! step 1's faults, in a group of three voters and a replica.

use std::cell::{Cell, RefCell};
use std::time::Duration;

use tokio::time::{Instant, timeout};
use wf_consensus::group::Role;

use super::super::TestResult;
use super::super::checks;
use super::super::disk::Appends;
use super::super::world::{Outcome, Seen, World, change, handing_over, pass, read, start, write};
use super::{SEEDS, client, faults, group, group_of, replaced, settle, simulate};

/// How long a leader that stops waits for another to lead (the node's
/// shutdown grace).
const HAND_OVER_WAIT: Duration = Duration::from_secs(5);

/// How long a test waits for an answer that should come far sooner.
const GIVE_UP: Duration = Duration::from_secs(60);

/// A running member that does not lead.
fn follower(world: &World) -> TestResult<u64> {
    let leading = world.leading();
    world
        .members()
        .into_iter()
        .find(|id| world.running(*id) && !leading.contains(id))
        .ok_or_else(|| "no member follows".into())
}

/// A member cut off from the others hears from no leader that answers; a
/// read there is refused once it looked for one for the reads' 5 s of
/// group time.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_read_on_a_member_cut_off_is_refused_in_group_time() -> TestResult {
    simulate(1, async {
        let world = group(1, Appends::Kept).await?;
        let cut = follower(&*world.try_borrow()?)?;
        world.try_borrow_mut()?.isolate(cut);
        let began = Instant::now();
        let seen = timeout(GIVE_UP, read(&world, cut)).await;
        let waited = began.elapsed();
        let history = world.try_borrow()?.history.join("\n");
        assert!(
            matches!(seen, Ok(Ok(Seen::Refused))),
            "{seen:?} after {waited:?}\n{history}"
        );
        assert!(
            waited <= Duration::from_secs(8),
            "refused after {waited:?}\n{history}"
        );
        Ok(())
    })
}

/// A role change asked of a member cut off is refused once the member
/// asked for up to the roles' 5 s, and the one ask under way ended (10 s),
/// of group time.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_role_change_asked_of_a_member_cut_off_is_refused_in_group_time() -> TestResult {
    simulate(1, async {
        let world = group(1, Appends::Kept).await?;
        let cut = follower(&*world.try_borrow()?)?;
        world.try_borrow_mut()?.isolate(cut);
        let began = Instant::now();
        let answer = timeout(GIVE_UP, change(&world, cut, (cut, Role::Replica))).await;
        let waited = began.elapsed();
        let history = world.try_borrow()?.history.join("\n");
        assert!(
            matches!(answer, Ok(Ok(Some(Err(_))))),
            "{answer:?} after {waited:?}\n{history}"
        );
        assert!(
            waited <= Duration::from_secs(16),
            "refused after {waited:?}\n{history}"
        );
        Ok(())
    })
}

/// A leader that stops hands leadership to another voter once every round
/// it decided is committed and nothing was appended for 200 ms of group
/// time (ADR-034).
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_leader_that_stops_hands_leadership_to_another_voter() -> TestResult {
    simulate(1, async {
        let world = group(1, Appends::Kept).await?;
        for value in 1..=5 {
            assert_eq!(write(&world, value).await?, Outcome::Acknowledged);
        }
        let leading = world.try_borrow()?.leading();
        let [leader] = leading[..] else {
            return Err(format!("not one leader: {leading:?}").into());
        };
        let began = Instant::now();
        let handed = handing_over(&world, leader, Duration::from_secs(5)).await?;
        let waited = began.elapsed();
        let history = world.try_borrow()?.history.join("\n");
        assert!(
            handed.is_some_and(|to| to != leader),
            "m{leader} handed over to {handed:?} after {waited:?}\n{history}"
        );
        assert!(
            waited <= Duration::from_secs(2),
            "handed over after {waited:?}\n{history}"
        );
        Ok(())
    })
}

/// Reads on members the seed draws, one after another, until `done`.
async fn reader(world: &RefCell<World>, done: &Cell<bool>) -> TestResult {
    while !done.get() {
        let id = {
            let mut world = world.try_borrow_mut()?;
            let members = world.members();
            let index = world.draws.index(members.len());
            members.get(index).copied().ok_or("no members")?
        };
        read(world, id).await?;
        let gap = world.try_borrow_mut()?.draws.within(10..200);
        pass(world, Duration::from_millis(gap)).await?;
    }
    Ok(())
}

/// A replica made a voter, then a voter made a replica, each asked of a
/// member the seed draws; nothing while no running member knows itself a
/// replica, or fewer than three know themselves voters.
async fn swap(world: &RefCell<World>) -> TestResult {
    let (asker, replica, voter) = {
        let mut world = world.try_borrow_mut()?;
        let roles = world.roles();
        let holding = |role: Role| -> Vec<u64> {
            roles
                .iter()
                .filter(|(_, held)| *held == role)
                .map(|(id, _)| *id)
                .collect()
        };
        let (replicas, voters) = (holding(Role::Replica), holding(Role::Voter));
        if replicas.is_empty() || voters.len() < 3 {
            return Ok(());
        }
        let members = world.members();
        let picks = (
            world.draws.index(members.len()),
            world.draws.index(replicas.len()),
            world.draws.index(voters.len()),
        );
        (
            members.get(picks.0).copied().ok_or("no members")?,
            replicas.get(picks.1).copied().ok_or("no replica")?,
            voters.get(picks.2).copied().ok_or("no voter")?,
        )
    };
    swapped(world, (asker, replica, voter)).await
}

/// Member `asker` asked to make `replica` a voter, then, once that was
/// answered made, `voter` a replica (ADR-041, step 6).
async fn swapped(world: &RefCell<World>, (asker, replica, voter): (u64, u64, u64)) -> TestResult {
    if change(world, asker, (replica, Role::Voter)).await? == Some(Ok(())) {
        change(world, asker, (voter, Role::Replica)).await?;
    }
    Ok(())
}

/// A swap whose promotion was not made demotes no voter, as an operator
/// swapping roles would not: a member cut off is refused the promotion and
/// asks for no demotion. Demoting anyway made groups of two voters (seeds
/// 2142 and 2979, ADR-041 step 5).
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_swap_whose_promotion_was_refused_demotes_no_voter() -> TestResult {
    simulate(1, async {
        let world = group_of(1, (3, 1), Appends::Kept).await?;
        let leader = leading_after_a_write(&world).await?;
        let cut = follower(&*world.try_borrow()?)?;
        let voter = [1, 2, 3]
            .into_iter()
            .find(|id| *id != leader && *id != cut)
            .ok_or("no third voter")?;
        world.try_borrow_mut()?.isolate(cut);
        timeout(GIVE_UP, swapped(&world, (cut, 4, voter))).await??;
        let history = world.try_borrow()?.history.join("\n");
        assert!(
            history.contains(&format!("m{cut} asked that m4 be a Voter: Some(Err(")),
            "{history}"
        );
        assert!(!history.contains("be a Replica"), "{history}");
        Ok(())
    })
}

/// The leader, while one member leads, stops as a node stops (ADR-034):
/// it takes no more writes and hands leadership on, then stops, and starts
/// again later.
async fn hand_over_and_stop(world: &RefCell<World>) -> TestResult {
    let leading = world.try_borrow()?.leading();
    let [leader] = leading[..] else {
        return Ok(());
    };
    let Some(stopping) = world.try_borrow()?.start_of(leader) else {
        return Ok(());
    };
    handing_over(world, leader, HAND_OVER_WAIT).await?;
    if !world.try_borrow_mut()?.retire(stopping) {
        return Ok(());
    }
    let away = world.try_borrow_mut()?.draws.within(100..3_000);
    pass(world, Duration::from_millis(away)).await?;
    start(world, leader).await
}

/// Role changes and hand-overs, a second or so apart, until `done`.
async fn roles(world: &RefCell<World>, done: &Cell<bool>) -> TestResult {
    while !done.get() {
        let gap = world.try_borrow_mut()?.draws.within(500..2_500);
        pass(world, Duration::from_millis(gap)).await?;
        // Drawn first: a borrow in the match would last through its arms.
        let kind = world.try_borrow_mut()?.draws.within(0..10);
        match kind {
            0..=5 => swap(world).await?,
            6..=8 => hand_over_and_stop(world).await?,
            _ => {}
        }
    }
    Ok(())
}

/// Three voters and a replica under the faults `seed` draws, while a
/// client writes, two read, and members change roles and hand over;
/// settled.
pub(super) async fn served(seed: u64) -> TestResult<World> {
    let world = group_of(seed, (3, 1), Appends::Kept).await?;
    let done = Cell::new(false);
    // Each boxed: together they would make one future of 20 KiB.
    let (written, first, second, faulted, changed) = futures_util::future::join5(
        Box::pin(client(&world, &done)),
        Box::pin(reader(&world, &done)),
        Box::pin(reader(&world, &done)),
        Box::pin(faults(&world, &done)),
        Box::pin(roles(&world, &done)),
    )
    .await;
    written?;
    first?;
    second?;
    faulted?;
    changed?;
    settle(&world).await?;
    Ok(world.into_inner())
}

/// How often `world`'s history holds each of `marks`.
fn counted(world: &World, marks: &[&str]) -> usize {
    world
        .history
        .iter()
        .filter(|line| marks.iter().any(|mark| line.contains(mark)))
        .count()
}

#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn reads_see_every_acknowledged_write_through_role_changes_and_hand_overs() -> TestResult {
    let mut failed = Vec::new();
    let mut tally = (0, 0, 0);
    // A leader hands over in few of the schedules: twice the seeds see it as
    // often as asked for below, whichever histories a change of code draws.
    for seed in SEEDS.into_iter().chain(300..312) {
        let world = simulate(seed, served(seed))?;
        let answered = world
            .reads
            .iter()
            .filter(|read| matches!(read.seen, Seen::Values(_)))
            .count();
        let changes = counted(&world, &[": Some(Ok(()))"]);
        let handed = counted(&world, &["handed over to Some"]);
        tally = (tally.0 + answered, tally.1 + changes, tally.2 + handed);
        let kept = checks::hold(&world).and_then(|()| {
            if world.acknowledged.len() < 20 || answered < 20 {
                return Err(format!(
                    "too little happened: {} writes acknowledged, {answered} reads answered",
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
    let (answered, changes, handed) = tally;
    assert!(
        changes >= SEEDS.len() && handed >= SEEDS.len(),
        "too few roles changed ({changes}) or leaders handed over ({handed}); {answered} reads"
    );
    Ok(())
}

/// The leader of a fresh group, once a write committed in its term.
pub(super) async fn leading_after_a_write(world: &RefCell<World>) -> TestResult<u64> {
    if write(world, 1).await? != Outcome::Acknowledged {
        return Err("the group took no write".into());
    }
    let leading = world.try_borrow()?.leading();
    let [leader] = leading[..] else {
        return Err(format!("{leading:?} lead").into());
    };
    Ok(leader)
}

/// A client gives up on a read as on a write. A read on a leader with a
/// write of its under way waits, once current, for a round after that
/// write; a leader cut off between the two commits that round only once the
/// network heals, so the client gives up after its wait, and the read is
/// noted unanswered instead of holding the scenario back for good. A long
/// run found it (seed 1149, ADR-041 step 4), its cut a few milliseconds
/// after the read was current; that cut is staged here, so the test holds
/// however production code moves a seed's history (step 5).
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_client_gives_up_on_a_read_whose_round_cannot_commit() -> TestResult {
    let world = simulate(1, async {
        let world = group(1, Appends::Kept).await?;
        let leader = leading_after_a_write(&world).await?;
        world.try_borrow_mut()?.cut_once_current = Some((leader, 2));
        let seen = timeout(GIVE_UP, read(&world, leader)).await;
        let history = world.try_borrow()?.history.join("\n");
        assert!(
            matches!(seen, Ok(Ok(Seen::Unanswered))),
            "{seen:?}\n{history}"
        );
        assert!(history.contains(&format!("m{leader} cut off")), "{history}");
        settle(&world).await?;
        Ok(world.into_inner())
    })?;
    let history = world.history.join("\n");
    checks::hold(&world).map_err(|broken| format!("{broken}\n{history}"))?;
    Ok(())
}

/// A client gives up on a role change too: one a leader appended before it
/// was cut off waits for a commit the leader cannot make until the network
/// heals. A long run found it (seed 1771, ADR-041 step 4); staged here. (A
/// leader cut off earlier refuses the change: ADR-053.)
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_client_gives_up_on_a_role_change_a_leader_cut_off_cannot_commit() -> TestResult {
    let world = simulate(1, async {
        let world = group(1, Appends::Kept).await?;
        let leader = leading_after_a_write(&world).await?;
        let other = follower(&*world.try_borrow()?)?;
        let cut = async {
            while world.try_borrow()?.votes(leader, other) {
                pass(&world, Duration::from_millis(1)).await?;
            }
            world.try_borrow_mut()?.isolate(leader);
            TestResult::Ok(())
        };
        let asked = timeout(GIVE_UP, change(&world, leader, (other, Role::Replica)));
        let (answer, cut) = futures_util::future::join(Box::pin(asked), Box::pin(cut)).await;
        cut?;
        let history = world.try_borrow()?.history.join("\n");
        assert!(matches!(answer, Ok(Ok(None))), "{answer:?}\n{history}");
        assert!(history.contains(": unanswered after"), "{history}");
        settle(&world).await?;
        Ok(world.into_inner())
    })?;
    let history = world.history.join("\n");
    checks::hold(&world).map_err(|broken| format!("{broken}\n{history}"))?;
    Ok(())
}

/// A leader cut off answers no role change from a membership another
/// leader changed since (ADR-043). Another member is elected and makes the
/// replica, m4, a voter; asked to make m4 a replica, the old leader, which
/// still sees itself leading and m4 a replica, must not answer that m4
/// already is one: no quorum confirms it leads, so it refuses for now. A
/// long run found it (seed 2915, ADR-041 step 5); staged here.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_leader_cut_off_answers_no_role_change_from_a_membership_changed_since() -> TestResult {
    let world = simulate(1, async {
        let world = group_of(1, (3, 1), Appends::Kept).await?;
        let old = leading_after_a_write(&world).await?;
        let new = replaced(&world, old).await?;
        let promoted = change(&world, new, (4, Role::Voter)).await?;
        if promoted != Some(Ok(())) {
            let history = world.try_borrow()?.history.join("\n");
            return Err(format!("m{new} did not make m4 a voter: {promoted:?}\n{history}").into());
        }
        let answer = timeout(GIVE_UP, change(&world, old, (4, Role::Replica))).await;
        let history = world.try_borrow()?.history.join("\n");
        assert!(
            matches!(
                &answer,
                Ok(Ok(Some(Err(refusal))))
                    if refusal == "ERR the group's leader cannot reach a quorum; try again"
            ),
            "{answer:?}\n{history}"
        );
        settle(&world).await?;
        Ok(world.into_inner())
    })?;
    let history = world.history.join("\n");
    checks::hold(&world).map_err(|broken| format!("{broken}\n{history}"))?;
    Ok(())
}

#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn the_same_seed_runs_the_same_history_with_reads_and_role_changes() -> TestResult {
    let first = simulate(7, served(7))?;
    let again = simulate(7, served(7))?;
    let changed = counted(&first, &["asked that", "hands over"]);
    assert!(
        first.reads.len() > 20 && changed > 2,
        "{}",
        first.history.join("\n")
    );
    assert_eq!(first.history, again.history);
    Ok(())
}

/// The seeds a long run found groups of two voters in (ADR-041, step 5):
/// a swap demoted a voter after a promotion that was not made (2142 and
/// 2979) or that a leader cut off answered made (2915), and the faults
/// then wiped one of the two voters, so the members that missed the last
/// writes never caught up.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn the_seeds_a_long_run_found_two_voters_in_settle_every_member() -> TestResult {
    for seed in [2142, 2915, 2979] {
        let world = simulate(seed, served(seed))?;
        let history = world.history.join("\n");
        checks::hold(&world).map_err(|broken| format!("seed {seed}: {broken}\n{history}"))?;
    }
    Ok(())
}
