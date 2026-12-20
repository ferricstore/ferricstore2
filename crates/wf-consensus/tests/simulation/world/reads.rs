//! Reads in the simulated world (ADR-041, step 3), answered as a node
//! answers them (ADR-018): the member's reader waits until it applied what
//! the leader had committed when the read arrived; the read then takes the
//! writes its machine holds and, unless every write its start proposed is
//! committed, waits for a round without changes on their lane, which fails
//! once one of them was lost, as a node's shard does (`wf-node`
//! `release_group`, `group_read_caught_up`). A read whose start stops
//! before it is answered gets no answer, at once, as a client of a stopped
//! node sees its connection drop.

use std::cell::RefCell;
use std::future::Future;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use futures_util::future::{Either, select};
use tokio::sync::oneshot;
use wf_consensus::group::{Proposer, Reader};

use super::super::TestResult;
use super::super::machine::Recorder;
use super::super::network::Start;
use super::{LOOK_EVERY, Serving, World};

/// What a read saw.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Seen {
    /// The writes the member's machine held, in order.
    Values(Vec<u64>),
    /// Refused: no leader known and answering in time, the member too far
    /// behind, or a write before it on its lane lost.
    Refused,
    /// The member was down, or stopped before it answered.
    Down,
    /// No answer within a client's wait, [`READ_WAIT`].
    Unanswered,
}

/// How long a client waits for a read's answer before it gives up, as it
/// does for a write: longer than a node takes to refuse a read it cannot
/// answer (its 5 s look for a leader, ADR-018). A read that came while the
/// member looked for another waits for that look too, up to about twice
/// as long; most reads given up on wait for a round that cannot commit, on
/// a leader cut off after they were current (ADR-041, step 5).
const READ_WAIT: Duration = Duration::from_secs(10);

/// A read, for the checks.
pub(crate) struct Read {
    pub(crate) member: u64,
    /// How many writes were acknowledged before it began.
    pub(crate) after: usize,
    /// The world's event numbers when it began and when it ended.
    pub(crate) began: u64,
    pub(crate) ended: u64,
    pub(crate) seen: Seen,
}

/// What a read on a running start reaches.
struct Reaching {
    start: Start,
    reader: Reader,
    proposer: Proposer,
    machine: Arc<Recorder>,
}

impl World {
    fn reaching(&self, id: u64) -> Option<Reaching> {
        let running = self.slots.get(&id)?.running.as_ref()?;
        Some(Reaching {
            start: running.start,
            reader: running.member.reader(),
            proposer: running.proposer.clone(),
            machine: Arc::clone(&running.machine),
        })
    }

    /// Has `start`'s member propose a write no client waits for, then cuts
    /// it off, if a test staged that for a read on it now current
    /// (`cut_once_current`).
    fn stage_cut(
        &mut self,
        start: Start,
        (proposer, machine): (&Proposer, &Arc<Recorder>),
    ) -> TestResult {
        let Some((member, value)) = self
            .cut_once_current
            .take_if(|(member, _)| *member == start.member)
        else {
            return Ok(());
        };
        let serving = Serving {
            id: member,
            start,
            proposer: proposer.clone(),
            machine: Arc::clone(machine),
        };
        drop(self.proposed(&serving, value)?);
        self.note(&format!(
            "write {value} via m{member}: proposed, no client waits"
        ));
        self.isolate(member);
        Ok(())
    }

    /// Whether `start` proposed a write that is not committed.
    fn behind(&self, start: Start) -> bool {
        self.uncommitted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&start)
            .is_some_and(|left| *left > 0)
    }
}

/// `waiting`'s outcome, or none once `start` stopped: a client of a node
/// that stopped sees its connection drop at once, while the stopped start's
/// tasks may answer only as they wind down.
pub(super) async fn unless_stopped<T>(
    world: &RefCell<World>,
    start: Start,
    waiting: impl Future<Output = T>,
) -> Option<T> {
    let watching = async {
        while world.try_borrow().is_ok_and(|world| world.runs(start)) {
            tokio::time::sleep(LOOK_EVERY).await;
        }
    };
    match select(Box::pin(waiting), Box::pin(watching)).await {
        Either::Left((outcome, _)) => Some(outcome),
        Either::Right(((), _)) => None,
    }
}

/// Reads on member `id`; what it saw is kept for the checks.
pub(crate) async fn read(world: &RefCell<World>, id: u64) -> TestResult<Seen> {
    let (began, after, reaching) = {
        let mut world = world.try_borrow_mut()?;
        (world.tick(), world.acknowledged.len(), world.reaching(id))
    };
    let seen = match reaching {
        Some(reaching) => match tokio::time::timeout(READ_WAIT, answered(world, reaching)).await {
            Ok(seen) => seen?,
            Err(_) => Seen::Unanswered,
        },
        None => Seen::Down,
    };
    let mut world = world.try_borrow_mut()?;
    let ended = world.tick();
    world.note(&format!("read on m{id}: {}", shown(&seen)));
    world.reads.push(Read {
        member: id,
        after,
        began,
        ended,
        seen: seen.clone(),
    });
    Ok(seen)
}

/// The answer to a read on `reaching`'s start.
async fn answered(world: &RefCell<World>, reaching: Reaching) -> TestResult<Seen> {
    let Reaching {
        start,
        reader,
        proposer,
        machine,
    } = reaching;
    let (sent, current) = oneshot::channel();
    reader.when_current(Box::new(move |current| {
        let _told = sent.send(current);
    }));
    let current = unless_stopped(world, start, current).await;
    let Some(current) = current.filter(|_| world.try_borrow().is_ok_and(|world| world.runs(start)))
    else {
        return Ok(Seen::Down);
    };
    // A reader that stops drops its reads unanswered.
    if !current.unwrap_or(false) {
        return Ok(Seen::Refused);
    }
    world
        .try_borrow_mut()?
        .stage_cut(start, (&proposer, &machine))?;
    let held = values(&machine.applied())?;
    if world.try_borrow()?.behind(start) {
        let (sent, finished) = oneshot::channel();
        proposer.propose(
            0,
            None,
            Box::new(move |outcome: Result<(), String>| {
                let _told = sent.send(outcome.is_ok());
            }),
        );
        let finished = unless_stopped(world, start, finished).await;
        let Some(finished) =
            finished.filter(|_| world.try_borrow().is_ok_and(|world| world.runs(start)))
        else {
            return Ok(Seen::Down);
        };
        if !finished.unwrap_or(false) {
            return Ok(Seen::Refused);
        }
    }
    Ok(Seen::Values(held))
}

/// The values of the writes a machine holds.
pub(crate) fn values(writes: &[Vec<u8>]) -> TestResult<Vec<u64>> {
    writes
        .iter()
        .map(|write| {
            let bytes = <[u8; 8]>::try_from(write.as_slice())?;
            Ok(u64::from_be_bytes(bytes))
        })
        .collect()
}

fn shown(seen: &Seen) -> String {
    match seen {
        Seen::Values(values) => format!("{} writes, the last {:?}", values.len(), values.last()),
        Seen::Refused => "refused".to_owned(),
        Seen::Down => "down".to_owned(),
        Seen::Unanswered => "unanswered".to_owned(),
    }
}
