//! The clients of a run (ADR-045), each operation recorded with when it was
//! sent, when its answer came and what the answer said. Four workers create
//! Flows, each in one of four partitions, and claim up to four due Flows of
//! a partition, or one claim in four of two, with a two-second lease. A
//! worker completes six leases in
//! eleven and fails, retries (a Flow's second retry fails it), releases,
//! moves to another state or cancels one each; after half the releases done
//! it completes the Flow too, which the release's fence must refuse. It acts on seven in ten at once, some after
//! extending the lease, abandons one for another claim to take once the
//! lease runs out, and acts on two late, when another claim may have taken
//! the Flow. Once in eight rounds it reads a recent Flow and, if the Flow
//! waits for a claim, cancels it at the fence it read, with no lease. A
//! worker sends to one member until an answer is not done, then to the
//! next: followers refuse writes (`reroute`), and a member may be down. Two
//! readers read a Flow, a recent one half the time, on any member. Each
//! client waits for an answer for a time of its own, half a second to five.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use crate::client::{To, WAIT};
use crate::commands::{self, Answer};
use crate::draws::Draws;
use crate::group::MEMBERS;
use crate::history::{Act, Change, Lease, Op, Outcome, Phase, Seen, Span};

/// The workers of a run, clients 0 to 3.
pub(crate) const WORKERS: usize = 4;

/// The readers of a run, the clients after the workers.
pub(crate) const READERS: usize = 2;

/// How long each client waits for an answer, workers first. A member that
/// led and is cut off or paused answers nothing for up to five seconds:
/// some clients leave it for the one that leads next, which then takes
/// writes and reads while the first still holds the others' (step 9).
const PATIENCE: [Duration; WORKERS + READERS] = [
    WAIT,
    Duration::from_secs(2),
    Duration::from_secs(1),
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_millis(500),
];

/// The partitions Flows are created in.
const PARTITIONS: u64 = 4;

/// One claim in this many names two partitions, `p0` and another: a node
/// of two shards keeps `p0` on one and the others on the other, so the
/// claim asks both shards, each in a round of its own (step 8).
const PAIRS: u64 = 4;

/// How many tries a change gets while its answers are not done.
const TRIES: usize = 3;

/// One round in this many, a worker reads a recent Flow, to cancel it if
/// it waits for a claim.
const CANCELS: u64 = 8;

/// How long a worker waits after an answer that is not done: while no
/// member leads, every member refuses at once.
const BACKOFF: Duration = Duration::from_millis(50);

/// What the clients share.
pub(crate) struct Shared {
    begun: Instant,
    /// Each member's HTTP port.
    ports: Vec<u16>,
    ops: Mutex<Vec<Op>>,
    /// Every Flow a create was sent for.
    flows: Mutex<Vec<String>>,
    /// Done answers the model could not read.
    strange: Mutex<Vec<String>>,
    stop: AtomicBool,
}

/// What the clients did.
pub(crate) struct Done {
    pub(crate) ops: Vec<Op>,
    pub(crate) flows: Vec<String>,
    pub(crate) strange: Vec<String>,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Shared {
    pub(crate) fn new(ports: Vec<u16>) -> Self {
        Self {
            begun: Instant::now(),
            ports,
            ops: Mutex::new(Vec::new()),
            flows: Mutex::new(Vec::new()),
            strange: Mutex::new(Vec::new()),
            stop: AtomicBool::new(false),
        }
    }

    /// The time on the run's clock.
    pub(crate) fn now(&self) -> Duration {
        self.begun.elapsed()
    }

    /// Tells every client to stop after its operation.
    pub(crate) fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
    }

    fn stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    /// What the clients did, once they stopped.
    pub(crate) fn done(&self) -> Done {
        Done {
            ops: std::mem::take(&mut *lock(&self.ops)),
            flows: std::mem::take(&mut *lock(&self.flows)),
            strange: std::mem::take(&mut *lock(&self.strange)),
        }
    }

    /// Sends `command` to `member` and records what `act` makes of its
    /// outcome, which it returns.
    fn record<T: Clone>(
        &self,
        client: usize,
        member: usize,
        command: impl FnOnce(To) -> Answer<T>,
        act: impl FnOnce(Outcome<T>) -> Act,
    ) -> Outcome<T> {
        let to = To {
            port: self.ports.get(member).copied().unwrap_or_default(),
            wait: PATIENCE.get(client).copied().unwrap_or(WAIT),
        };
        let start = self.now();
        let Answer { outcome, strange } = command(to);
        let span = Span {
            start,
            end: self.now(),
        };
        if let Some(strange) = strange {
            lock(&self.strange).push(format!("client {client} at {span:?}: {strange}"));
        }
        let act = act(outcome.clone());
        lock(&self.ops).push(Op { client, span, act });
        outcome
    }
}

/// Runs worker `client` until the clients stop.
pub(crate) fn work(shared: &Shared, client: usize, seed: u64) {
    let mut worker = Worker {
        shared,
        client,
        name: format!("w{client}"),
        draws: Draws::new(seed),
        member: client % MEMBERS,
        late: Vec::new(),
        made: 0,
    };
    while !shared.stopped() {
        worker.cycle();
    }
}

/// Runs reader `client` until the clients stop.
pub(crate) fn read(shared: &Shared, client: usize, seed: u64) {
    let mut draws = Draws::new(seed);
    while !shared.stopped() {
        let recent = draws.below(2) == 0;
        let back = draws.index(20);
        let any = draws.below(u64::MAX);
        let member = draws.index(MEMBERS);
        let pause = draws.millis(1, 10);
        let flow = {
            let flows = lock(&shared.flows);
            let count = flows.len();
            let index = if recent {
                count.saturating_sub(back.saturating_add(1))
            } else {
                usize::try_from(any)
                    .unwrap_or_default()
                    .checked_rem(count)
                    .unwrap_or_default()
            };
            flows.get(index).cloned()
        };
        if let Some(flow) = flow {
            shared.record(
                client,
                member,
                |to| commands::read(to, &flow),
                |outcome| Act::Read {
                    flow: flow.clone(),
                    member,
                    outcome,
                },
            );
        }
        thread::sleep(pause);
    }
}

/// One worker's state.
struct Worker<'s> {
    shared: &'s Shared,
    client: usize,
    name: String,
    draws: Draws,
    /// The member it sends to.
    member: usize,
    /// Leases to act on late, each with when and the change to send.
    late: Vec<(Duration, Change, Lease)>,
    /// The Flows it created.
    made: u64,
}

impl Worker<'_> {
    fn cycle(&mut self) {
        self.create();
        let partitions = self.partitions();
        for lease in self.claim(&partitions) {
            self.handle(lease);
        }
        self.act_late();
        if self.draws.below(CANCELS) == 0 {
            self.cancel_waiting();
        }
        thread::sleep(self.draws.millis(0, 10));
    }

    /// Sends to the next member, after a while, once an answer is not
    /// done.
    fn follow<T>(&mut self, outcome: &Outcome<T>) {
        if outcome.done().is_none() {
            self.member = self.member.wrapping_add(1) % MEMBERS;
            thread::sleep(BACKOFF);
        }
    }

    fn create(&mut self) {
        let flow = format!("p{}-c{}-{}", self.made % PARTITIONS, self.client, self.made);
        self.made = self.made.wrapping_add(1);
        lock(&self.shared.flows).push(flow.clone());
        let outcome = self.shared.record(
            self.client,
            self.member,
            |to| commands::create(to, &flow),
            |outcome| Act::Create {
                flow: flow.clone(),
                outcome,
            },
        );
        self.follow(&outcome);
    }

    /// The partitions a claim names: one, or `p0` and another.
    fn partitions(&mut self) -> Vec<String> {
        if self.draws.below(PAIRS) == 0 {
            let other = self.draws.below(PARTITIONS.saturating_sub(1));
            return vec!["p0".to_owned(), format!("p{}", other.saturating_add(1))];
        }
        vec![format!("p{}", self.draws.below(PARTITIONS))]
    }

    fn claim(&mut self, partitions: &[String]) -> Vec<Lease> {
        let outcome = self.shared.record(
            self.client,
            self.member,
            |to| commands::claim(to, &self.name, partitions),
            |outcome| Act::Claim {
                partitions: partitions.to_vec(),
                outcome,
            },
        );
        self.follow(&outcome);
        outcome.done().cloned().unwrap_or_default()
    }

    /// Acts on the lease: completes it six times in eleven, and fails,
    /// retries, releases, moves or cancels it once each; at once seven times in ten,
    /// three in ten of those after extending it; never once, leaving the
    /// lease to run out; and late twice.
    fn handle(&mut self, lease: Lease) {
        let timing = self.draws.below(10);
        let change = match self.draws.below(11) {
            0..=5 => Change::Complete,
            6 => Change::Fail,
            7 => Change::Retry,
            8 => Change::Release,
            9 => Change::Transition,
            _ => Change::Cancel,
        };
        let extend = self.draws.below(10) < 3;
        let late = self.draws.millis(2_500, 4_000);
        match timing {
            0..=6 => {
                if extend {
                    self.act(Change::Extend, &lease, 1);
                }
                self.act(change, &lease, TRIES);
            }
            7 => {}
            _ => {
                let due = self.shared.now().saturating_add(late);
                self.late.push((due, change, lease));
            }
        }
    }

    fn act_late(&mut self) {
        let now = self.shared.now();
        let (due, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.late)
            .into_iter()
            .partition(|(at, _, _)| *at <= now);
        self.late = waiting;
        for (_, change, lease) in due {
            self.act(change, &lease, TRIES);
        }
    }

    /// Sends `change` under the lease.
    fn act(&mut self, change: Change, lease: &Lease, tries: usize) {
        let command = |to| commands::change(to, change, lease);
        let done = self.change(change, &lease.flow, lease.fence, tries, command);
        // A worker that goes on after it gave its Flow back.
        if done && change == Change::Release && self.draws.below(2) == 0 {
            self.act(Change::Complete, lease, 1);
        }
    }

    /// Reads one of the twenty Flows created last and, if it waits for a
    /// claim, cancels it at the fence read, with no lease: a claim in
    /// between makes the cancel stale.
    fn cancel_waiting(&mut self) {
        let back = self.draws.index(20);
        let flow = {
            let flows = lock(&self.shared.flows);
            let index = flows.len().checked_sub(back.saturating_add(1));
            index.and_then(|index| flows.get(index).cloned())
        };
        let Some(flow) = flow else {
            return;
        };
        let member = self.member;
        let read = self.shared.record(
            self.client,
            member,
            |to| commands::read(to, &flow),
            |outcome| Act::Read {
                flow: flow.clone(),
                member,
                outcome,
            },
        );
        self.follow(&read);
        if let Outcome::Done(Seen::Present {
            phase: Phase::Waiting,
            fence,
            ..
        }) = read
        {
            let command = |to| commands::cancel(to, &flow, fence, None);
            let _done = self.change(Change::Cancel, &flow, fence, TRIES, command);
        }
    }

    /// Sends `change` to `flow` at `fence` as `command` does, trying the
    /// next member while an answer is not done, `tries` times at most:
    /// whether it was done.
    fn change(
        &mut self,
        change: Change,
        flow: &str,
        fence: u64,
        tries: usize,
        command: impl Fn(To) -> Answer<()>,
    ) -> bool {
        for _ in 0..tries {
            let outcome = self
                .shared
                .record(self.client, self.member, &command, |outcome| Act::Change {
                    change,
                    flow: flow.to_owned(),
                    fence,
                    outcome,
                });
            self.follow(&outcome);
            if outcome.done().is_some() {
                return true;
            }
            if self.shared.stopped() {
                return false;
            }
        }
        false
    }
}
