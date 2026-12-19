//! The simulated world (ADR-041): a group's members over the simulated
//! network and disks, on the runtime the test runs on; what the scenarios do
//! to it, and the history of what happened, in group time.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::{Arc, Once};
use std::time::Duration;

use tokio::time::Instant;
use wf_consensus::group::{MAX_FRAME_BYTES, Member, MemberConfig, Proposer};
use wf_ports::consensus::log::{ConsensusLog, ReplicatedMachine, SnapshotStore};

use super::TestResult;
use super::disk::{Appends, Disk, Image, Shelf};
use super::draws::Draws;
use super::machine::Recorder;
use super::network::{Bound, Endpoint, Network, Start};

/// How long a write may wait for its outcome.
const WRITE_WAIT: Duration = Duration::from_secs(3);
/// How often the world looks at who leads.
const LOOK_EVERY: Duration = Duration::from_millis(10);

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
    member: Member<Endpoint>,
    proposer: Proposer,
    machine: Arc<Recorder>,
}

struct Slot {
    address: String,
    disk: Disk,
    starts: u64,
    /// The millisecond this start waits to hear a leader before it stands.
    patience: u64,
    running: Option<Running>,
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
    /// The member seen leading each term.
    leaders: BTreeMap<u64, u64>,
    shown: Option<(u64, u64)>,
    pub(crate) violations: Vec<String>,
    /// The writes acknowledged, in the order they were.
    pub(crate) acknowledged: Vec<u64>,
}

thread_local! {
    static PANICS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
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
    /// A group of `size` members, each a voter, none started, on disks that
    /// keep `appends` so.
    pub(crate) fn new(seed: u64, size: u64, appends: Appends) -> Self {
        record_panics();
        let mut draws = Draws::new(seed);
        let peers: BTreeMap<u64, String> = (1..=size).map(|id| (id, format!("m{id}"))).collect();
        let network = Network::new(draws.next(), &peers);
        let slots = peers
            .iter()
            .map(|(id, address)| {
                let slot = Slot {
                    address: address.clone(),
                    disk: Disk::new(draws.next(), appends),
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
            leaders: BTreeMap::new(),
            shown: None,
            violations: Vec::new(),
            acknowledged: Vec::new(),
        }
    }

    pub(crate) fn members(&self) -> Vec<u64> {
        self.peers.keys().copied().collect()
    }

    pub(crate) fn note(&mut self, what: &str) {
        let at = self.origin.elapsed().as_millis();
        self.history.push(format!("{at:>7} ms  {what}"));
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
            voter: true,
            listener: self.network.listen(start, &slot.address),
            snapshot_every: 0,
            keep_logs: 1_000,
            max_frame_bytes: MAX_FRAME_BYTES,
            election_timeout: patience..patience.saturating_add(1),
        };
        let stores: (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>) =
            (Arc::new(slot.disk.open()), Arc::new(Shelf));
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
    /// its disk keeps what was durable and a drawn part of what was not.
    pub(crate) fn crash(&mut self, id: u64) {
        self.stop(id, false);
    }

    /// Crashes member `id` and loses its disk.
    pub(crate) fn wipe(&mut self, id: u64) {
        self.stop(id, true);
    }

    fn stop(&mut self, id: u64, wiped: bool) {
        let Some(slot) = self.slots.get_mut(&id) else {
            return;
        };
        let Some(running) = slot.running.take() else {
            return;
        };
        self.network.crash(running.start);
        if wiped {
            slot.disk.wipe();
        } else {
            slot.disk.crash();
        }
        // Its tasks, `OpenRaft`'s included, are fenced off and wind down.
        drop(running);
        self.note(&format!(
            "m{id} {}",
            if wiped { "wiped" } else { "crashed" }
        ));
    }

    pub(crate) fn isolate(&mut self, id: u64) {
        self.network.isolate(id);
        self.note(&format!("m{id} cut off"));
    }

    pub(crate) fn heal(&mut self) {
        self.network.heal();
        self.note("the network heals");
    }

    /// Whether every member but `id` runs and may vote: then `id` may lose
    /// its disk without the group losing a committed entry.
    pub(crate) fn others_vote(&self, id: u64) -> bool {
        self.slots
            .iter()
            .filter(|(other, _)| **other != id)
            .all(|(_, slot)| slot.running.is_some() && slot.disk.seen().voter)
    }

    /// Looks at who leads: two members leading in one term break Raft.
    fn observe(&mut self) {
        let leading: Vec<(u64, u64)> = self
            .slots
            .iter()
            .filter_map(|(id, slot)| slot.running.as_ref().map(|running| (*id, running)))
            .filter(|(_, running)| running.member.leads())
            .map(|(id, running)| (running.member.term(), id))
            .collect();
        for (term, id) in leading {
            match self.leaders.entry(term) {
                Entry::Vacant(vacant) => {
                    vacant.insert(id);
                }
                Entry::Occupied(occupied) if *occupied.get() != id => {
                    let other = *occupied.get();
                    let what = format!("m{id} and m{other} both lead term {term}");
                    self.violations.push(what);
                }
                Entry::Occupied(_) => {}
            }
            if self.shown != Some((term, id)) {
                self.shown = Some((term, id));
                self.note(&format!("m{id} leads term {term}"));
            }
        }
    }

    fn leader(&self) -> Option<(u64, Proposer)> {
        self.slots.iter().find_map(|(id, slot)| {
            let running = slot.running.as_ref()?;
            running
                .member
                .leads()
                .then(|| (*id, running.proposer.clone()))
        })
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

/// Starts member `id` again on its disk, with a new epoch and machine.
pub(crate) async fn start(world: &RefCell<World>, id: u64) -> TestResult {
    let (config, stores, machine, (epoch, start)) = world.try_borrow_mut()?.prepare(id)?;
    let applying: Arc<dyn ReplicatedMachine> = Arc::clone(&machine) as _;
    let (member, proposer) = Member::starting(config, stores, applying, epoch).await?;
    let running = Running {
        start,
        member,
        proposer,
        machine,
    };
    world.try_borrow_mut()?.started(id, running)
}

/// Writes `value` through the member that leads, if one does, and waits for
/// its outcome.
pub(crate) async fn write(world: &RefCell<World>, value: u64) -> TestResult<Outcome> {
    let leader = world.try_borrow()?.leader();
    let Some((id, proposer)) = leader else {
        world
            .try_borrow_mut()?
            .note(&format!("write {value}: no leader"));
        return Ok(Outcome::NoLeader);
    };
    let (sent, answer) = tokio::sync::oneshot::channel();
    let body = value.to_be_bytes().to_vec();
    proposer.propose(
        0,
        Some(body),
        Box::new(move |outcome| {
            let _told = sent.send(outcome);
        }),
    );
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

/// Lets `length` of group time pass, looking at who leads as it does.
pub(crate) async fn pass(world: &RefCell<World>, length: Duration) -> TestResult {
    let now = Instant::now();
    let until = now.checked_add(length).unwrap_or(now);
    loop {
        world.try_borrow_mut()?.observe();
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Ok(());
        }
        tokio::time::sleep(left.min(LOOK_EVERY)).await;
    }
}
