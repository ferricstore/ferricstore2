//! Commands that only the leader decides, passed on to it by a member that
//! does not lead (ADR-064), so that a client need not find the leader for
//! them. What a command says is the node's own: this layer carries the
//! question to the leader's machine and its answer back.
//!
//! A command is asked again only while nothing was done: no leader known, the
//! one known not reached or no longer leading. One that was sent and not
//! answered is never sent again, since it may have been decided.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use openraft::RaftMetrics;
use openraft::type_config::alias::WatchReceiverOf;
use openraft::type_config::async_runtime::watch::WatchReceiver;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::Instant;
use wf_ports::consensus::log::ReplicatedMachine;

use super::Config;
use super::peer::{self, Answer};
use super::transport::Transport;
use super::wire::{Recipient, Response};

/// How a member that does not lead refuses a command passed on to it.
pub(super) const NOT_LED: &str = "this member does not lead";
/// The refusal of a command whose outcome its machine never told.
const NOT_TOLD: &str = "the outcome is not known";

/// How long after a command came a leader is looked for that takes it, as
/// for a read (ADR-018).
const LOOK_FOR: Duration = Duration::from_secs(5);
/// How long the leader has to decide and commit it.
const ANSWER_IN: Duration = Duration::from_secs(10);
/// How long to wait before the next try.
const AGAIN: Duration = Duration::from_millis(50);
/// The most commands on their way at once, each over a connection of its own.
const AT_ONCE: usize = 16;
/// The most bytes of all that were passed on and have no answer yet.
const ROOM: usize = 16 * 1024 * 1024;
/// What one takes of them besides its words.
const EACH: usize = 1024;

/// Why a command passed on has no answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unanswered {
    /// No leader took it: nothing was done.
    NotLed,
    /// Others were on their way all the time it could wait: nothing was done.
    Busy,
    /// It was sent to the leader and its answer did not come: it may have
    /// been done.
    Lost,
}

/// Called once with the leader's answer to a command passed on.
pub type Passed = Box<dyn FnOnce(Result<Vec<u8>, Unanswered>) + Send>;

/// Who waits for an answer: told once, also when the member stops before
/// there is one.
struct Waiter {
    done: Option<Passed>,
    /// Its part of [`ROOM`]; none for one that found no room.
    room: Option<OwnedSemaphorePermit>,
    /// Whether the command may have been sent.
    asking: bool,
}

impl Waiter {
    fn of(done: Passed) -> Self {
        Self {
            done: Some(done),
            room: None,
            asking: false,
        }
    }

    fn tell(mut self, answer: Result<Vec<u8>, Unanswered>) {
        self.end(answer);
    }

    fn end(&mut self, answer: Result<Vec<u8>, Unanswered>) {
        self.room = None;
        if let Some(done) = self.done.take() {
            done(answer);
        }
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        self.end(Err(if self.asking {
            Unanswered::Lost
        } else {
            Unanswered::NotLed
        }));
    }
}

/// A command, when it came, and who waits for its answer.
struct Question {
    words: Vec<u8>,
    came: Instant,
    waiter: Waiter,
}

/// Passes commands on to the leader; clones share it.
#[derive(Clone)]
pub struct Passing {
    questions: mpsc::UnboundedSender<Question>,
    /// [`ROOM`]: whoever asked may be gone, and its request with it, while
    /// its command still waits.
    room: Arc<Semaphore>,
}

impl Passing {
    /// Has the leader answer `question`
    /// ([`ReplicatedMachine::asked`]), this member's own machine if it leads
    /// by then; `done` with the answer, or why there is none.
    pub fn pass(&self, question: Vec<u8>, done: Passed) {
        let mut waiter = Waiter::of(done);
        // One larger than all the room takes all of it.
        let takes = question.len().saturating_add(EACH).min(ROOM);
        let room = u32::try_from(takes)
            .ok()
            .and_then(|takes| Arc::clone(&self.room).try_acquire_many_owned(takes).ok());
        if room.is_none() {
            return waiter.tell(Err(Unanswered::Busy));
        }
        waiter.room = room;
        let question = Question {
            words: question,
            came: Instant::now(),
            waiter,
        };
        // One that comes after the member stopped is dropped, and so told.
        let _sent = self.questions.send(question);
    }
}

/// What a member knows of its group now.
type Known = WatchReceiverOf<Config, RaftMetrics<Config>>;

/// Where a member is: every member's Raft address, itself, and its frame
/// limit.
type Place = (BTreeMap<u64, String>, Recipient, u32);

/// How a member asks the leader.
struct Asker<T> {
    known: Known,
    place: Place,
    transport: T,
    machine: Arc<dyn ReplicatedMachine>,
}

/// The handle and the loop to run on the group's runtime.
pub(super) fn start<T: Transport>(
    known: Known,
    place: Place,
    transport: T,
    machine: &Arc<dyn ReplicatedMachine>,
) -> (Passing, impl Future<Output = ()> + Send + use<T>) {
    let (questions, waiting) = mpsc::unbounded_channel();
    let asker = Asker {
        known,
        place,
        transport,
        machine: Arc::clone(machine),
    };
    let room = Arc::new(Semaphore::new(ROOM));
    let passing = Passing { questions, room };
    (passing, run(Arc::new(asker), waiting))
}

async fn run<T: Transport>(asker: Arc<Asker<T>>, mut waiting: mpsc::UnboundedReceiver<Question>) {
    let turns = Arc::new(Semaphore::new(AT_ONCE));
    // Those on their way stop with the member.
    let mut asking = JoinSet::new();
    while let Some(mut question) = waiting.recv().await {
        while asking.try_join_next().is_some() {}
        let left = LOOK_FOR.saturating_sub(question.came.elapsed());
        let turn = tokio::time::timeout(left, Arc::clone(&turns).acquire_owned()).await;
        let Ok(Ok(turn)) = turn else {
            question.waiter.tell(Err(Unanswered::Busy));
            continue;
        };
        let asker = Arc::clone(&asker);
        question.waiter.asking = true;
        asking.spawn(async move {
            let answer = asker.ask(&question.words, question.came).await;
            drop(turn);
            question.waiter.tell(answer);
        });
    }
}

impl<T: Transport> Asker<T> {
    /// The leader's answer to `question`, which came at `came`.
    async fn ask(&self, question: &[u8], came: Instant) -> Result<Vec<u8>, Unanswered> {
        while came.elapsed() < LOOK_FOR {
            match self.once(question).await {
                Answer::Told(answer) => return Ok(answer),
                Answer::Lost => return Err(Unanswered::Lost),
                Answer::Unknown => return Err(Unanswered::NotLed),
                Answer::NotLed => tokio::time::sleep(AGAIN).await,
            }
        }
        Err(Unanswered::NotLed)
    }

    /// Asks the leader this member knows, itself included.
    async fn once(&self, question: &[u8]) -> Answer {
        let (peers, itself, limit) = &self.place;
        let leader = self.known.borrow_watched().current_leader;
        let Some(leader) = leader else {
            return Answer::NotLed;
        };
        if leader == itself.member {
            return own(&self.machine, question.to_vec()).await;
        }
        let Some(address) = peers.get(&leader) else {
            return Answer::NotLed;
        };
        let recipient = Recipient {
            member: leader,
            ..*itself
        };
        let to = (&self.transport, address.as_str());
        peer::pass(to, (recipient, *limit), question, ANSWER_IN).await
    }
}

/// What `machine`, this member's own, answers in time.
async fn own(machine: &Arc<dyn ReplicatedMachine>, question: Vec<u8>) -> Answer {
    let (tell, told) = oneshot::channel();
    machine.asked(
        question,
        Box::new(move |answer| {
            // Whoever asked may have gone.
            let _sent = tell.send(answer);
        }),
    );
    match tokio::time::timeout(ANSWER_IN, told).await {
        Ok(Ok(Some(answer))) => Answer::Told(answer),
        Ok(Ok(None)) => Answer::NotLed,
        Ok(Err(_)) | Err(_) => Answer::Lost,
    }
}

/// The response to a command another member passed on to `machine`.
pub(super) async fn answered(
    machine: Option<&Arc<dyn ReplicatedMachine>>,
    question: Vec<u8>,
) -> Response {
    let Some(machine) = machine else {
        return Response::Failed(NOT_LED.to_owned());
    };
    match own(machine, question).await {
        Answer::Told(answer) => Response::Told(answer),
        Answer::NotLed => Response::Failed(NOT_LED.to_owned()),
        Answer::Unknown | Answer::Lost => Response::Failed(NOT_TOLD.to_owned()),
    }
}
