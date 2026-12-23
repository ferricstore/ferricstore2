//! A role change is made only while a majority of the voters it leaves may
//! vote (ADR-053): made otherwise, it can commit nothing until enough of
//! them do, and a leader that stops meanwhile leaves a group that never
//! elects another.

use std::cell::RefCell;
use std::time::Duration;

use tokio::time::Instant;
use wf_consensus::group::Role;

use super::super::TestResult;
use super::super::checks;
use super::super::disk::Appends;
use super::super::world::{Outcome, World, change, pass, start, write};
use super::reads_and_roles::leading_after_a_write;
use super::{group_of, settle, simulate};

/// What the leader refuses such a change with.
const TOO_FEW: &str = "ERR too few of the voters this leaves may vote now";

/// Asks the leader `leader` for a change it must refuse; then write `value`
/// must be acknowledged.
async fn refused(
    world: &RefCell<World>,
    leader: u64,
    asked: (u64, Role),
    value: u64,
) -> TestResult {
    let answer = change(world, leader, asked).await?;
    let written = write(world, value).await?;
    let history = world.try_borrow()?.history.join("\n");
    assert!(
        matches!(&answer, Some(Err(refusal)) if refusal.starts_with(TOO_FEW)),
        "{answer:?}\n{history}"
    );
    assert_eq!(written, Outcome::Acknowledged, "{history}");
    Ok(())
}

/// The leader of a group of three voters and replica 4, and the two voters
/// that follow it.
async fn three_and_a_replica() -> TestResult<(RefCell<World>, u64, [u64; 2])> {
    let world = group_of(1, (3, 1), Appends::Kept).await?;
    let leader = leading_after_a_write(&world).await?;
    let mut followers = (1..=3).filter(|id| *id != leader);
    let followers = [
        followers.next().ok_or("no follower")?,
        followers.next().ok_or("no second follower")?,
    ];
    Ok((world, leader, followers))
}

/// Settles `world` and checks what holds then.
async fn settled(world: RefCell<World>) -> TestResult {
    settle(&world).await?;
    let world = world.into_inner();
    let history = world.history.join("\n");
    checks::hold(&world).map_err(|broken| format!("{broken}\n{history}").into())
}

/// Two of three voters commit while the third is down. Demoting one of the
/// two would leave a group of two, one of them down: no write would commit
/// until it is back. Once it is, the same change is made.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn no_voter_is_demoted_while_the_group_needs_it() -> TestResult {
    simulate(1, async {
        let (world, leader, [down, needed]) = three_and_a_replica().await?;
        world.try_borrow_mut()?.crash(down);
        refused(&world, leader, (needed, Role::Replica), 2).await?;
        start(&world, down).await?;
        let made = change(&world, leader, (needed, Role::Replica)).await?;
        let history = world.try_borrow()?.history.join("\n");
        assert_eq!(made, Some(Ok(())), "{history}");
        settled(world).await
    })
}

/// Promoting a replica that is down, while a voter is down too, would make
/// a group of four that needs three, with two running. The voter that is
/// down may be demoted meanwhile: the two left both vote.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn no_replica_is_promoted_into_a_group_that_could_not_commit() -> TestResult {
    simulate(1, async {
        let (world, leader, [down, _]) = three_and_a_replica().await?;
        world.try_borrow_mut()?.crash(down);
        world.try_borrow_mut()?.crash(4);
        refused(&world, leader, (4, Role::Voter), 2).await?;
        let made = change(&world, leader, (down, Role::Replica)).await?;
        let written = write(&world, 3).await?;
        let history = world.try_borrow()?.history.join("\n");
        assert_eq!(made, Some(Ok(())), "{history}");
        assert_eq!(written, Outcome::Acknowledged, "{history}");
        settled(world).await
    })
}

/// Seed 29321's history, staged: a voter lost its disk and may not vote
/// before the replica, which is down, tells it what it holds. Demoting the
/// other follower would leave the leader and that voter; the leader then
/// crashes, and neither could ever elect the other.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn no_voter_is_demoted_while_one_left_lost_its_data() -> TestResult {
    simulate(1, async {
        let (world, leader, [lost, needed]) = three_and_a_replica().await?;
        world.try_borrow_mut()?.crash(4);
        world.try_borrow_mut()?.wipe(lost);
        start(&world, lost).await?;
        let answer = change(&world, leader, (needed, Role::Replica)).await?;
        world.try_borrow_mut()?.crash(leader);
        let history = world.try_borrow()?.history.join("\n");
        settled(world).await?;
        assert!(
            matches!(&answer, Some(Err(refusal)) if refusal.starts_with(TOO_FEW)),
            "{answer:?}\n{history}"
        );
        Ok(())
    })
}

/// A leader cut off cannot commit a change, and it hears from no other
/// voter: it refuses the change in group time instead of keeping it in its
/// log for as long as it is cut off.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_leader_cut_off_refuses_a_change() -> TestResult {
    simulate(1, async {
        let (world, leader, [other, _]) = three_and_a_replica().await?;
        world.try_borrow_mut()?.isolate(leader);
        let began = Instant::now();
        let answer = change(&world, leader, (other, Role::Replica)).await?;
        let waited = began.elapsed();
        let history = world.try_borrow()?.history.join("\n");
        assert!(
            matches!(&answer, Some(Err(refusal)) if refusal.starts_with(TOO_FEW)),
            "{answer:?}\n{history}"
        );
        assert!(waited <= Duration::from_secs(8), "{waited:?}\n{history}");
        assert!(world.try_borrow()?.votes(leader, other), "{history}");
        settled(world).await
    })
}

/// Two demotions asked half a second apart, in a group of four with one
/// voter cut off: either leaves three voters of which two vote, both leave
/// two of which one does. While the leader asks the voters for the second,
/// which takes a second with one cut off, the first is made; the second
/// counts the voters again and is refused.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn of_two_demotions_at_once_one_the_group_cannot_carry_is_refused() -> TestResult {
    simulate(1, async {
        let world = group_of(1, (4, 0), Appends::Kept).await?;
        let leader = leading_after_a_write(&world).await?;
        let others: Vec<u64> = (1..=4).filter(|id| *id != leader).collect();
        let [cut, first, second] = others[..] else {
            return Err(format!("{others:?} follow m{leader}").into());
        };
        world.try_borrow_mut()?.isolate(cut);
        let later = async {
            pass(&world, Duration::from_millis(500)).await?;
            change(&world, leader, (second, Role::Replica)).await
        };
        let asked = change(&world, leader, (first, Role::Replica));
        let (made, refused) = futures_util::future::join(Box::pin(asked), Box::pin(later)).await;
        let written = write(&world, 2).await?;
        let history = world.try_borrow()?.history.join("\n");
        assert_eq!(made?, Some(Ok(())), "{history}");
        let refused = refused?;
        assert!(
            matches!(&refused, Some(Err(refusal)) if refusal.starts_with(TOO_FEW)),
            "{refused:?}\n{history}"
        );
        assert_eq!(written, Outcome::Acknowledged, "{history}");
        settled(world).await
    })
}
