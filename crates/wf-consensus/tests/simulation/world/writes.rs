//! Writes in the simulated world (ADR-041): one goes to a member whose
//! machine serves, which takes it as decided before it is proposed.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::oneshot;

use super::super::TestResult;
use super::super::network::Start;
use super::{Serving, World};

/// How long a write may wait for its outcome.
const WRITE_WAIT: Duration = Duration::from_secs(3);

/// What a write came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Acknowledged,
    Refused,
    Unknown,
    NoLeader,
    /// The leader's node, or most of its group, has no room for it
    /// (ADR-060).
    NoRoom,
}

/// Writes `value` through a member whose machine serves, if one does: the
/// machine takes it as decided, then the member proposes it. Waits for its
/// outcome; a write the group loses stops the start that decided it.
pub(crate) async fn write(world: &RefCell<World>, value: u64) -> TestResult<Outcome> {
    let (id, answer) = {
        let mut world = world.try_borrow_mut()?;
        let Some(serving) = world.serving() else {
            world.note(&format!("write {value}: no leader"));
            return Ok(Outcome::NoLeader);
        };
        if !world.space(serving.id)?.takes() {
            let id = serving.id;
            world.note(&format!("write {value}: no room on m{id} or most others"));
            return Ok(Outcome::NoRoom);
        }
        (serving.id, world.proposed(&serving, value)?)
    };
    let (outcome, why) = match tokio::time::timeout(WRITE_WAIT, answer).await {
        Ok(Ok(Ok(()))) => (Outcome::Acknowledged, String::new()),
        Ok(Ok(Err(why))) => (Outcome::Refused, why),
        Ok(Err(_)) | Err(_) => (Outcome::Unknown, String::new()),
    };
    let mut world = world.try_borrow_mut()?;
    if outcome == Outcome::Acknowledged {
        world.acknowledged.push(value);
    }
    world.note(&format!("write {value} via m{id}: {outcome:?} {why}"));
    Ok(outcome)
}

impl World {
    /// Has `serving`'s machine take `value` as decided and its member
    /// propose it, counted not committed until it is; the answer is how its
    /// round ended. A start whose write the group loses stops.
    pub(super) fn proposed(
        &self,
        serving: &Serving,
        value: u64,
    ) -> TestResult<oneshot::Receiver<Result<(), String>>> {
        let body = value.to_be_bytes().to_vec();
        if !serving.machine.decide(body.clone()) {
            let id = serving.id;
            return Err(format!("m{id}'s machine served and refused write {value}").into());
        }
        let (lost, uncommitted) = (Arc::clone(&self.lost), Arc::clone(&self.uncommitted));
        let start = serving.start;
        count(&uncommitted, start, true);
        let (sent, answer) = oneshot::channel();
        serving.proposer.propose(
            0,
            Some(body),
            Box::new(move |outcome: Result<(), String>| {
                if outcome.is_ok() {
                    count(&uncommitted, start, false);
                } else {
                    lost.lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(start);
                }
                let _told = sent.send(outcome);
            }),
        );
        Ok(answer)
    }
}

/// Counts one more write of `start` not committed, or one fewer.
fn count(uncommitted: &Mutex<BTreeMap<Start, u64>>, start: Start, more: bool) {
    let mut uncommitted = uncommitted.lock().unwrap_or_else(PoisonError::into_inner);
    let left = uncommitted.entry(start).or_default();
    *left = if more {
        left.saturating_add(1)
    } else {
        left.saturating_sub(1)
    };
}
