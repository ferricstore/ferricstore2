//! Role changes and hand-overs in the simulated world (ADR-041, step 3): a
//! change asked of any member, which asks the leader it knows (ADR-020);
//! and a member that stops as a node does (ADR-034): its machine takes no
//! more writes and, as the leader, it hands leadership to the most
//! up-to-date voter once every round it decided is committed, then stops.
//! Also who leads and each member's role, as the members know them.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::timeout;
use wf_consensus::group::Role;

use super::super::TestResult;
use super::super::network::Start;
use super::World;
use super::reads::unless_stopped;

impl World {
    /// The running members that lead, as each knows it.
    pub(crate) fn leading(&self) -> Vec<u64> {
        self.slots
            .iter()
            .filter(|(_, slot)| {
                slot.running
                    .as_ref()
                    .is_some_and(|running| running.member.leads())
            })
            .map(|(id, _)| *id)
            .collect()
    }

    /// Stops `start` if it still runs, as a node stops once it handed
    /// over: as a crash does, since the node's shutdown closes its log and
    /// snapshot store, which the fences do. Whether it stopped it.
    pub(crate) fn retire(&mut self, start: Start) -> bool {
        let stopped = self.runs(start) && self.stop(start.member, false);
        if stopped {
            self.note(&format!("m{} stops", start.member));
        }
        stopped
    }

    /// The start member `id` runs, if it runs.
    pub(crate) fn start_of(&self, id: u64) -> Option<Start> {
        let running = self.slots.get(&id)?.running.as_ref()?;
        Some(running.start)
    }

    /// Whether member `id` runs and, as it knows its group, `voter` votes.
    pub(crate) fn votes(&self, id: u64, voter: u64) -> bool {
        self.slots
            .get(&id)
            .and_then(|slot| slot.running.as_ref())
            .is_some_and(|running| {
                let sets = running.member.voters();
                sets.iter().any(|voters| voters.contains(&voter))
            })
    }

    /// Each running member's role, as it knows it.
    pub(crate) fn roles(&self) -> Vec<(u64, Role)> {
        self.slots
            .iter()
            .filter_map(|(id, slot)| {
                let running = slot.running.as_ref()?;
                Some((*id, running.member.role()))
            })
            .collect()
    }
}

/// How long a client waits for a role change's answer before it gives up:
/// twice what a member takes to give up asking the leader (10 s for an
/// answer, then 5 s of asking again, `roles.rs`). A change asked of the
/// leader itself waits for its commit, which a leader cut off makes only
/// once the network heals.
const CHANGE_WAIT: Duration = Duration::from_secs(30);

/// Asks member `asker` to give member `member` `role`: its answer, or none
/// when `asker` is down, stops before it answers, or does not answer
/// within [`CHANGE_WAIT`].
pub(crate) async fn change(
    world: &RefCell<World>,
    asker: u64,
    (member, role): (u64, Role),
) -> TestResult<Option<Result<(), String>>> {
    let (sent, answer) = oneshot::channel();
    let start = {
        let world = world.try_borrow()?;
        let Some(running) = world
            .slots
            .get(&asker)
            .and_then(|slot| slot.running.as_ref())
        else {
            return Ok(None);
        };
        running.member.change(
            (member, role),
            Box::new(move |outcome| {
                let _told = sent.send(outcome);
            }),
        );
        running.start
    };
    let request = format!("m{asker} asked that m{member} be a {role:?}");
    let Ok(outcome) = timeout(CHANGE_WAIT, unless_stopped(world, start, answer)).await else {
        let what = format!("{request}: unanswered after {CHANGE_WAIT:?}");
        world.try_borrow_mut()?.note(&what);
        return Ok(None);
    };
    let outcome = outcome.and_then(Result::ok);
    world
        .try_borrow_mut()?
        .note(&format!("{request}: {outcome:?}"));
    Ok(outcome)
}

/// Has member `id` stop taking writes and, as the leader, hand leadership
/// on: the member that leads then, once one other than `id` does within
/// `wait`; none when `id` is down.
pub(crate) async fn handing_over(
    world: &RefCell<World>,
    id: u64,
    wait: Duration,
) -> TestResult<Option<u64>> {
    let member = {
        let world = world.try_borrow()?;
        let Some(running) = world.slots.get(&id).and_then(|slot| slot.running.as_ref()) else {
            return Ok(None);
        };
        running.machine.stop_serving();
        Rc::clone(&running.member)
    };
    world
        .try_borrow_mut()?
        .note(&format!("m{id} takes no more writes and hands over"));
    let handed = member.handing_over(wait).await;
    world
        .try_borrow_mut()?
        .note(&format!("m{id} handed over to {handed:?}"));
    Ok(handed)
}
