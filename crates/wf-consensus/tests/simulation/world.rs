//! The simulated world (ADR-041): a group's members over the simulated
//! network and disks, on the runtime the test runs on; what the scenarios do
//! to it, and the history of what happened, in group time. A write goes to
//! a member whose machine serves, which takes it as decided before it is
//! proposed; a start whose write the group then loses stops, as a node
//! does (ADR-018), and starts again. Reads, role changes and hand-overs
//! are the children's (step 3).

mod founding;
mod reads;
mod roles;

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::sync::{Arc, Mutex, Once, PoisonError};
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time::Instant;
use wf_consensus::group::{MAX_FRAME_BYTES, Member, MemberConfig, Proposer};
use wf_ports::consensus::log::{ConsensusLog, ReplicatedMachine, SnapshotStore};

use super::TestResult;
use super::disk::{Appends, Disk, Image};
use super::draws::Draws;
use super::machine::Recorder;
use super::network::{Bound, Endpoint, Network, Start};
use super::shelf::Shelf;

pub(crate) use reads::{Read, Seen, read};
pub(crate) use roles::{change, handing_over};

/// How long a write may wait for its outcome.
const WRITE_WAIT: Duration = Duration::from_secs(3);
/// How often the world looks at who leads.
const LOOK_EVERY: Duration = Duration::from_millis(10);
/// How often a node looks for a lost round, in milliseconds (its lifeline).
const LOST_CHECK: u64 = 200;
/// Entries applied between a member's snapshots, and the entries its log
/// keeps behind one: few, so members install snapshots often.
const SNAPSHOT_EVERY: u64 = 10;
const KEEP_LOGS: u64 = 5;

/// What a write came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Acknowledged,
    Refused,
    Unknown,
    NoLeader,
}

struct Running {
    start: Start,
    /// Shared with a hand-over under way, which outlives a stop.
    member: Rc<Member<Endpoint>>,
    proposer: Proposer,
    machine: Arc<Recorder>,
}

struct Slot {
    address: String,
    /// Whether it joins its group as a voter or as a replica (ADR-020).
    voter: bool,
    disk: Disk,
    shelf: Shelf,
    starts: u64,
    /// The millisecond this start waits to hear a leader before it stands.
    patience: u64,
    running: Option<Running>,
}

/// A member whose machine serves: its start, proposer and machine.
struct Serving {
    id: u64,
    start: Start,
    proposer: Proposer,
    machine: Arc<Recorder>,
}

/// What a start is given.
type Starting = (
    MemberConfig<Bound>,
    (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>),
    Arc<Recorder>,
    (u64, Start),
);

pub(crate) struct World {
    origin: Instant,
    pub(crate) draws: Draws,
    network: Network,
    peers: BTreeMap<u64, String>,
    slots: BTreeMap<u64, Slot>,
    epochs: u64,
    pub(crate) history: Vec<String>,
    /// Each term and member seen leading it: `OpenRaft`'s leader id, under
    /// which a term may have more than one leader, one after another.
    leaders: BTreeSet<(u64, u64)>,
    /// The writes acknowledged, in the order they were.
    pub(crate) acknowledged: Vec<u64>,
    /// The starts whose writes were lost, as their proposals report.
    lost: Arc<Mutex<Vec<Start>>>,
    /// When each start that lost a write stops.
    stopping: BTreeMap<Start, Instant>,
    /// Each start's writes not committed, as a shard counts the rounds it
    /// proposed whose commit has not finished (`wf-node` `committed_seqs`):
    /// a lost one never finishes.
    uncommitted: Arc<Mutex<BTreeMap<Start, u64>>>,
    /// The reads made, in the order they ended.
    pub(crate) reads: Vec<Read>,
    /// A member and a value: once a read on the member is current, the
    /// member proposes a write of the value, which no client waits for, and
    /// is cut off, so the read waits for a round after a write that cannot
    /// commit (ADR-041, step 5).
    pub(crate) cut_once_current: Option<(u64, u64)>,
    /// Events counted, to order reads against one another.
    events: u64,
}

thread_local! {
    static PANICS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    /// The history of this thread's world, kept also here: a scenario that
    /// stops drops its world, and a long run still prints what it ran.
    static NOTES: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

static HOOK: Once = Once::new();

/// Keeps the panics of tasks on this thread, which the runtime would
/// otherwise swallow: `OpenRaft` panics when its own invariants break.
fn record_panics() {
    HOOK.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            keep(info);
            previous(info);
        }));
    });
}

/// Adds the panic to this thread's list.
fn keep(info: &std::panic::PanicHookInfo<'_>) {
    PANICS.with(|panics| {
        if let Ok(mut panics) = panics.try_borrow_mut() {
            panics.push(info.to_string());
        }
    });
}

impl World {
    /// A group of `voters` members that join as voters and then `replicas`
    /// that join as replicas, none started, on disks that keep `appends` so.
    pub(crate) fn new(seed: u64, (voters, replicas): (u64, u64), appends: Appends) -> Self {
        record_panics();
        drop(Self::notes());
        let mut draws = Draws::new(seed);
        let size = voters.saturating_add(replicas);
        let peers: BTreeMap<u64, String> = (1..=size).map(|id| (id, format!("m{id}"))).collect();
        let network = Network::new(draws.next(), &peers);
        let slots = peers
            .iter()
            .map(|(id, address)| {
                let slot = Slot {
                    address: address.clone(),
                    voter: *id <= voters,
                    disk: Disk::new(draws.next(), appends),
                    shelf: Shelf::default(),
                    starts: 0,
                    patience: 0,
                    running: None,
                };
                (*id, slot)
            })
            .collect();
        Self {
            origin: Instant::now(),
            draws,
            network,
            peers,
            slots,
            epochs: 0,
            history: Vec::new(),
            leaders: BTreeSet::new(),
            acknowledged: Vec::new(),
            lost: Arc::default(),
            stopping: BTreeMap::new(),
            uncommitted: Arc::default(),
            reads: Vec::new(),
            cut_once_current: None,
            events: 0,
        }
    }

    /// The next event's number.
    fn tick(&mut self) -> u64 {
        self.events = self.events.saturating_add(1);
        self.events
    }

    pub(crate) fn members(&self) -> Vec<u64> {
        self.peers.keys().copied().collect()
    }

    pub(crate) fn note(&mut self, what: &str) {
        let at = self.origin.elapsed().as_millis();
        let line = format!("{at:>7} ms  {what}");
        NOTES.with(|notes| {
            if let Ok(mut notes) = notes.try_borrow_mut() {
                notes.push(line.clone());
            }
        });
        self.history.push(line);
    }

    /// A patience no other member has, from the seed.
    fn patience(&mut self, id: u64) -> u64 {
        loop {
            let drawn = self.draws.within(500..1_000);
            let taken = self
                .slots
                .iter()
                .any(|(other, slot)| *other != id && slot.patience == drawn);
            if !taken {
                return drawn;
            }
        }
    }

    fn prepare(&mut self, id: u64) -> TestResult<Starting> {
        let patience = self.patience(id);
        self.epochs = self.epochs.saturating_add(1);
        let epoch = self.epochs;
        let slot = self.slots.get_mut(&id).ok_or("no such member")?;
        slot.starts = slot.starts.saturating_add(1);
        slot.patience = patience;
        let start = Start {
            member: id,
            count: slot.starts,
        };
        let config = MemberConfig {
            id,
            peers: self.peers.clone(),
            voter: slot.voter,
            listener: self.network.listen(start, &slot.address),
            snapshot_every: SNAPSHOT_EVERY,
            keep_logs: KEEP_LOGS,
            max_frame_bytes: MAX_FRAME_BYTES,
            election_timeout: patience..patience.saturating_add(1),
        };
        let stores: (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>) =
            (Arc::new(slot.disk.open()), Arc::new(slot.shelf.open()));
        let what = format!("m{id} starts ({}), waits {patience} ms", slot.starts);
        self.note(&what);
        Ok((
            config,
            stores,
            Arc::new(Recorder::default()),
            (epoch, start),
        ))
    }

    fn started(&mut self, id: u64, running: Running) -> TestResult {
        self.slots.get_mut(&id).ok_or("no such member")?.running = Some(running);
        Ok(())
    }

    pub(crate) fn running(&self, id: u64) -> bool {
        self.slots
            .get(&id)
            .is_some_and(|slot| slot.running.is_some())
    }

    /// Stops member `id` at once, as a crash would: its connections reset,
    /// its disk keeps what was durable and a drawn part of what was not,
    /// and its adopted snapshot.
    pub(crate) fn crash(&mut self, id: u64) {
        if self.stop(id, false) {
            self.note(&format!("m{id} crashed"));
        }
    }

    /// Crashes member `id` and loses its disk.
    pub(crate) fn wipe(&mut self, id: u64) {
        if self.stop(id, true) {
            self.note(&format!("m{id} wiped"));
        }
    }

    /// Stops member `id` if it runs; whether it did.
    fn stop(&mut self, id: u64, wiped: bool) -> bool {
        let Some(slot) = self.slots.get_mut(&id) else {
            return false;
        };
        let Some(running) = slot.running.take() else {
            return false;
        };
        self.network.crash(running.start);
        if wiped {
            slot.disk.wipe();
            slot.shelf.wipe();
        } else {
            slot.disk.crash();
            slot.shelf.crash();
        }
        // Its tasks, `OpenRaft`'s included, are fenced off and wind down.
        drop(running);
        true
    }

    /// Whether `start` is its member's running start.
    fn runs(&self, start: Start) -> bool {
        self.slots
            .get(&start.member)
            .and_then(|slot| slot.running.as_ref())
            .is_some_and(|running| running.start == start)
    }

    /// Looks at who leads, and stops each start that lost a write once its
    /// node would have seen the loss: a node looks every [`LOST_CHECK`]
    /// milliseconds, so the seed draws when within them. Returns the
    /// members stopped, to start again.
    fn look(&mut self) -> Vec<u64> {
        self.observe();
        let reported =
            std::mem::take(&mut *self.lost.lock().unwrap_or_else(PoisonError::into_inner));
        let now = Instant::now();
        for start in reported {
            if self.runs(start) && !self.stopping.contains_key(&start) {
                let wait = self.draws.within(0..LOST_CHECK);
                let at = now.checked_add(Duration::from_millis(wait)).unwrap_or(now);
                self.stopping.insert(start, at);
                self.note(&format!(
                    "m{} lost a write; stops in {wait} ms",
                    start.member
                ));
            }
        }
        let due: Vec<Start> = self
            .stopping
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(start, _)| *start)
            .collect();
        let mut stopped = Vec::new();
        for start in due {
            self.stopping.remove(&start);
            if self.runs(start) && self.stop(start.member, false) {
                self.note(&format!("m{} stops for its lost write", start.member));
                stopped.push(start.member);
            }
        }
        stopped
    }

    pub(crate) fn isolate(&mut self, id: u64) {
        self.network.isolate(id);
        self.note(&format!("m{id} cut off"));
    }

    pub(crate) fn heal(&mut self) {
        self.network.heal();
        self.note("the network heals");
    }

    /// Whether member `id` may lose its disk: every other member runs and
    /// may vote, so the group loses no committed entry, and in each voter
    /// set a running member knows, the voters but `id` are a majority, so
    /// they can elect a leader for `id` to catch up from (ADR-041, step 6).
    pub(crate) fn may_wipe(&self, id: u64) -> bool {
        let others_vote = self
            .slots
            .iter()
            .filter(|(other, _)| **other != id)
            .all(|(_, slot)| slot.running.is_some() && slot.disk.seen().voter);
        let kept = |voters: &BTreeSet<u64>| {
            let left = voters.iter().filter(|voter| **voter != id).count();
            left.saturating_mul(2) > voters.len()
        };
        others_vote
            && self
                .slots
                .values()
                .filter_map(|slot| slot.running.as_ref())
                .all(|running| running.member.voters().iter().all(kept))
    }

    /// Notes who leads, once for each term and member: `OpenRaft`'s leader
    /// id (`leader_id_adv`) lets a member lead a term another led, so two
    /// leaders of one term break nothing by themselves; the log and machine
    /// checks hold what they could break (ADR-041, step 4).
    fn observe(&mut self) {
        let leading: Vec<(u64, u64)> = self
            .slots
            .iter()
            .filter_map(|(id, slot)| slot.running.as_ref().map(|running| (*id, running)))
            .filter(|(_, running)| running.member.leads())
            .map(|(id, running)| (running.member.term(), id))
            .collect();
        for (term, id) in leading {
            if self.leaders.insert((term, id)) {
                self.note(&format!("m{id} leads term {term}"));
            }
        }
    }

    /// A member whose machine serves, to write through, drawn by the seed
    /// when several do: one may serve still after it lost the lead.
    fn serving(&mut self) -> Option<Serving> {
        let mut serving: Vec<Serving> = self
            .slots
            .iter()
            .filter_map(|(id, slot)| {
                let running = slot.running.as_ref()?;
                running.machine.serves().then(|| Serving {
                    id: *id,
                    start: running.start,
                    proposer: running.proposer.clone(),
                    machine: Arc::clone(&running.machine),
                })
            })
            .collect();
        let index = if serving.len() > 1 {
            self.draws.index(serving.len())
        } else {
            0
        };
        (index < serving.len()).then(|| serving.swap_remove(index))
    }

    /// Every member's log as its readers see it.
    pub(crate) fn logs(&self) -> Vec<(u64, Image)> {
        self.slots
            .iter()
            .map(|(id, slot)| (*id, slot.disk.seen()))
            .collect()
    }

    /// What every running member's machine applied.
    pub(crate) fn machines(&self) -> Vec<(u64, Vec<Vec<u8>>)> {
        self.slots
            .iter()
            .filter_map(|(id, slot)| {
                let running = slot.running.as_ref()?;
                Some((*id, running.machine.applied()))
            })
            .collect()
    }

    /// The snapshots member `id`'s machine installed since it started.
    pub(crate) fn installs(&self, id: u64) -> usize {
        self.slots
            .get(&id)
            .and_then(|slot| slot.running.as_ref())
            .map_or(0, |running| running.machine.installs())
    }

    /// The history of the world this thread made last, taken: the whole
    /// of it, though the world stopped and was dropped.
    pub(crate) fn notes() -> Vec<String> {
        NOTES
            .with(|notes| {
                notes
                    .try_borrow_mut()
                    .map(|mut notes| std::mem::take(&mut *notes))
            })
            .unwrap_or_default()
    }

    /// The panics this thread's tasks met.
    pub(crate) fn panics() -> Vec<String> {
        PANICS
            .with(|panics| {
                panics
                    .try_borrow_mut()
                    .map(|mut panics| std::mem::take(&mut *panics))
            })
            .unwrap_or_default()
    }
}

/// Starts member `id` again on its disk, with a new epoch and machine; a
/// member still running is a fault of the scenario.
pub(crate) async fn start(world: &RefCell<World>, id: u64) -> TestResult {
    if world.try_borrow()?.running(id) {
        return Err(format!("m{id} was started while it ran").into());
    }
    let (config, stores, machine, (epoch, start)) = world.try_borrow_mut()?.prepare(id)?;
    let applying: Arc<dyn ReplicatedMachine> = Arc::clone(&machine) as _;
    let (member, proposer) = Member::starting(config, stores, applying, epoch).await?;
    let running = Running {
        start,
        member: Rc::new(member),
        proposer,
        machine,
    };
    world.try_borrow_mut()?.started(id, running)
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
    fn proposed(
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

/// Lets `length` of group time pass, looking at who leads as it does and
/// starting again each member that stopped for a lost write.
pub(crate) async fn pass(world: &RefCell<World>, length: Duration) -> TestResult {
    let now = Instant::now();
    let until = now.checked_add(length).unwrap_or(now);
    loop {
        let stopped = world.try_borrow_mut()?.look();
        for id in stopped {
            start(world, id).await?;
        }
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Ok(());
        }
        tokio::time::sleep(left.min(LOOK_EVERY)).await;
    }
}
