//! The clients of a run (ADR-045), each operation recorded with when it was
//! sent, when its answer came and what the answer said. Four workers create
//! Flows, each in one of four partitions, and claim up to four due Flows of
//! a partition with a two-second lease: they complete most, some after
//! extending the lease, abandon some for another claim to take once the
//! lease runs out, and complete some late, when another claim may have
//! taken the Flow. A worker sends to one member until an answer is not
//! done, then to the next: followers refuse writes (`reroute`), and a
//! member may be down. Two readers read a Flow, a recent one half the time,
//! on any member.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use crate::commands::{self, Answer};
use crate::draws::Draws;
use crate::group::MEMBERS;
use crate::history::{Act, Lease, Op, Outcome, Span};

/// The workers of a run, clients 0 to 3.
pub(crate) const WORKERS: usize = 4;

/// The readers of a run, the clients after the workers.
pub(crate) const READERS: usize = 2;

/// The partitions Flows are created in.
const PARTITIONS: u64 = 4;

/// How many tries a complete gets while its answers are not done.
const TRIES: usize = 3;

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
        command: impl FnOnce(u16) -> Answer<T>,
        act: impl FnOnce(Outcome<T>) -> Act,
    ) -> Outcome<T> {
        let port = self.ports.get(member).copied().unwrap_or_default();
        let start = self.now();
        let Answer { outcome, strange } = command(port);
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
                |port| commands::read(port, &flow),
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
    /// Leases to complete late, each with when.
    late: Vec<(Duration, Lease)>,
    /// The Flows it created.
    made: u64,
}

impl Worker<'_> {
    fn cycle(&mut self) {
        self.create();
        let partition = format!("p{}", self.draws.below(PARTITIONS));
        for lease in self.claim(&partition) {
            self.handle(lease);
        }
        self.complete_late();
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
            |port| commands::create(port, &flow),
            |outcome| Act::Create {
                flow: flow.clone(),
                outcome,
            },
        );
        self.follow(&outcome);
    }

    fn claim(&mut self, partition: &str) -> Vec<Lease> {
        let outcome = self.shared.record(
            self.client,
            self.member,
            |port| commands::claim(port, &self.name, partition),
            |outcome| Act::Claim { outcome },
        );
        self.follow(&outcome);
        outcome.done().cloned().unwrap_or_default()
    }

    /// Completes seven leases in ten, three in ten of those after
    /// extending them; abandons one; and completes one late.
    fn handle(&mut self, lease: Lease) {
        let choice = self.draws.below(10);
        let extend = self.draws.below(10) < 3;
        let late = self.draws.millis(2_500, 4_000);
        match choice {
            0..=6 => {
                if extend {
                    self.extend(&lease);
                }
                self.complete(&lease);
            }
            7 => {}
            _ => {
                let due = self.shared.now().saturating_add(late);
                self.late.push((due, lease));
            }
        }
    }

    fn extend(&mut self, lease: &Lease) {
        let outcome = self.shared.record(
            self.client,
            self.member,
            |port| commands::extend(port, lease),
            |outcome| Act::Extend {
                flow: lease.flow.clone(),
                fence: lease.fence,
                outcome,
            },
        );
        self.follow(&outcome);
    }

    /// Completes the lease, trying the next member while an answer is not
    /// done.
    fn complete(&mut self, lease: &Lease) {
        for _ in 0..TRIES {
            let outcome = self.shared.record(
                self.client,
                self.member,
                |port| commands::complete(port, lease),
                |outcome| Act::Complete {
                    flow: lease.flow.clone(),
                    fence: lease.fence,
                    outcome,
                },
            );
            self.follow(&outcome);
            if outcome.done().is_some() || self.shared.stopped() {
                return;
            }
        }
    }

    fn complete_late(&mut self) {
        let now = self.shared.now();
        let (due, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.late)
            .into_iter()
            .partition(|(at, _)| *at <= now);
        self.late = waiting;
        for (_, lease) in due {
            self.complete(&lease);
        }
    }
}
