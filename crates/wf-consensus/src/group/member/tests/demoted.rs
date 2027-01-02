//! A leader demoted to a replica leads on until every round its shards
//! decided is committed, then hands leadership on (ADR-020): a shard that
//! was deciding a round when the member was demoted hands that round on
//! after the demotion, and losing it would stop the node.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use tokio::runtime::Runtime;
use wf_ports::consensus::log::{
    Applied, Captured, CommittedProposal, ConsensusLog, ReplicatedMachine, SnapshotSource,
    SnapshotStore,
};
use wf_storage::log::{EntryLog, GroupLogLimits};
use wf_storage::snapshot::files::group::GroupSnapshots;

use super::super::super::MAX_FRAME_BYTES;
use super::super::super::roles::Role;
use super::super::super::testing::{Root, TestResult, runtime};
use super::super::{ELECTION_TIMEOUT, Member, MemberConfig, Proposer};

/// How long a step may take here.
const WAIT: Duration = Duration::from_secs(30);

type Outcome = Result<(), String>;

/// A machine with one shard that decides a round for as long as it serves, and
/// hands it on when it is told to.
struct Deciding {
    proposer: Arc<OnceLock<Proposer>>,
    serving: Mutex<bool>,
    /// Whether the round is still to be handed on.
    owes: AtomicBool,
    outcome: Sender<Outcome>,
}

impl Deciding {
    fn serves(&self) -> bool {
        *self.serving.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Its shard hands on the round it was deciding.
    fn hand_on(&self) -> TestResult {
        let outcome = self.outcome.clone();
        self.proposer.get().ok_or("no proposer")?.propose(
            0,
            Some(b"decided before the demotion".to_vec()),
            Box::new(move |result| {
                let _sent = outcome.send(result);
            }),
        );
        self.owes.store(false, Ordering::Release);
        Ok(())
    }
}

impl ReplicatedMachine for Deciding {
    fn apply(&self, _proposals: Vec<CommittedProposal>, done: Applied) {
        done(Ok(()));
    }

    fn promote(&self, done: Applied) {
        *self.serving.lock().unwrap_or_else(PoisonError::into_inner) = true;
        self.owes.store(true, Ordering::Release);
        done(Ok(()));
    }

    fn demote(&self) {
        *self.serving.lock().unwrap_or_else(PoisonError::into_inner) = false;
    }

    fn quiet(&self) -> bool {
        !self.owes.load(Ordering::Acquire)
    }

    fn snapshot(&self, _done: Captured) -> bool {
        false
    }

    fn install(&self, _snapshot: Box<dyn SnapshotSource>, done: Applied) {
        done(Ok(()));
    }
}

struct Started {
    member: Member,
    proposer: Proposer,
    machine: Arc<Deciding>,
    outcomes: Receiver<Outcome>,
    _runtime: Runtime,
}

/// Three voting members under `root`, each on its own runtime.
fn three(root: &Root) -> TestResult<BTreeMap<u64, Started>> {
    let mut listeners = BTreeMap::new();
    let mut peers = BTreeMap::new();
    for id in 1..=3 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        peers.insert(id, listener.local_addr()?.to_string());
        listeners.insert(id, listener);
    }
    let mut members = BTreeMap::new();
    for (id, listener) in listeners {
        // The store makes the root; the log makes only its own directory.
        let store = Arc::new(GroupSnapshots::open(
            &root.path().join(format!("snapshots{id}")),
        )?);
        let log = Arc::new(EntryLog::open(
            &root.path().join(format!("log{id}")),
            GroupLogLimits::default(),
        )?);
        let config = MemberConfig {
            id,
            peers: peers.clone(),
            voter: true,
            listener,
            snapshot_every: 0,
            keep_logs: 10,
            max_frame_bytes: MAX_FRAME_BYTES,
            election_timeout: ELECTION_TIMEOUT,
            reserves: Arc::new(wf_ports::consensus::reserves::Ample),
        };
        let runtime = runtime()?;
        let stores: (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>) = (log as _, store as _);
        let slot = Arc::new(OnceLock::new());
        let (outcome, outcomes) = mpsc::channel();
        let machine = Arc::new(Deciding {
            proposer: Arc::clone(&slot),
            serving: Mutex::new(false),
            owes: AtomicBool::new(false),
            outcome,
        });
        let port = Arc::clone(&machine) as _;
        let (member, proposer) =
            Member::start_with_proposer(runtime.handle(), config, stores, port, &slot)?;
        members.insert(
            id,
            Started {
                member,
                proposer,
                machine,
                outcomes,
                _runtime: runtime,
            },
        );
    }
    Ok(members)
}

/// The member that leads and whose machine serves, once one other than
/// `not` does.
fn serving(members: &BTreeMap<u64, Started>, not: Option<u64>) -> TestResult<u64> {
    let until = Instant::now() + WAIT;
    while Instant::now() < until {
        let leads = members.iter().find(|(id, started)| {
            Some(**id) != not && started.member.leads() && started.proposer.is_leading()
        });
        if let Some((id, _)) = leads {
            return Ok(*id);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    Err("no member serves".into())
}

/// Has `asked` give member `member` its role.
fn change(asked: &Started, (member, role): (u64, Role)) -> TestResult {
    let (sender, changed) = mpsc::channel();
    asked.member.change(
        (member, role),
        Box::new(move |outcome| {
            let _sent = sender.send(outcome);
        }),
    );
    Ok(changed.recv_timeout(WAIT)??)
}

/// Waits until `holds`, which `what` says in words.
fn until(what: &str, holds: impl Fn() -> bool) -> TestResult {
    let until = Instant::now() + WAIT;
    while !holds() {
        if Instant::now() > until {
            return Err(format!("never: {what}").into());
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}

/// Demotes `leader`, the member `id`, and waits until it takes no more.
fn demoted(leader: &Started, id: u64) -> TestResult {
    change(leader, (id, Role::Replica))?;
    until("the demoted leader takes no more", || {
        !leader.machine.serves()
    })
}

/// A round that a shard was deciding while its member was demoted, and hands
/// on `late` after that, commits; another member leads then.
fn commits(late: Duration) -> TestResult {
    let root = Root::new();
    let members = three(&root)?;
    let first = serving(&members, None)?;
    let leader = members.get(&first).ok_or("no leader")?;
    demoted(leader, first)?;
    std::thread::sleep(late);
    leader.machine.hand_on()?;
    leader.outcomes.recv_timeout(WAIT)??;
    // Leadership then goes to a voter.
    serving(&members, Some(first))?;
    for (_, started) in members {
        started.member.shutdown();
    }
    Ok(())
}

/// The round a shard was deciding while its member was demoted commits:
/// the member still leads, in the term the round was decided in.
#[test]
fn a_round_decided_before_a_demotion_and_handed_on_after_it_commits() -> TestResult {
    commits(Duration::ZERO)
}

/// So does one of a shard that got no processor for a while: no time is long
/// enough to tell that none is still on its way.
#[test]
fn a_round_handed_on_long_after_a_demotion_commits() -> TestResult {
    commits(Duration::from_secs(1))
}

/// A leader demoted and made a voter again at once, before it handed
/// leadership on, does not stay a leader that takes nothing: a member serves.
#[test]
fn a_leader_made_a_voter_again_at_once_leaves_a_member_that_serves() -> TestResult {
    let root = Root::new();
    let members = three(&root)?;
    let first = serving(&members, None)?;
    let leader = members.get(&first).ok_or("no leader")?;
    demoted(leader, first)?;
    leader.machine.hand_on()?;
    change(leader, (first, Role::Voter))?;
    until("a member serves", || {
        members.values().any(|started| started.machine.serves())
    })?;
    for (_, started) in members {
        started.member.shutdown();
    }
    Ok(())
}
