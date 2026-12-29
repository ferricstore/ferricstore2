//! A leader demoted to a replica leads on until every round its shards
//! decided is committed, then hands leadership on (ADR-020): a shard that
//! was deciding a round when the member was demoted hands that round on
//! after the demotion, and losing it would stop the node.

use std::collections::BTreeMap;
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

/// A machine with one shard that is deciding a round when the member is
/// demoted: it hands the round on right after.
struct Deciding {
    proposer: Arc<OnceLock<Proposer>>,
    serving: Mutex<bool>,
    outcome: Sender<Outcome>,
}

impl ReplicatedMachine for Deciding {
    fn apply(&self, _proposals: Vec<CommittedProposal>, done: Applied) {
        done(Ok(()));
    }

    fn promote(&self, done: Applied) {
        *self.serving.lock().unwrap_or_else(PoisonError::into_inner) = true;
        done(Ok(()));
    }

    fn demote(&self) {
        let served =
            std::mem::take(&mut *self.serving.lock().unwrap_or_else(PoisonError::into_inner));
        let Some(proposer) = self.proposer.get().filter(|_| served) else {
            return;
        };
        let outcome = self.outcome.clone();
        proposer.propose(
            0,
            Some(b"decided before the demotion".to_vec()),
            Box::new(move |result| {
                let _sent = outcome.send(result);
            }),
        );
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
            outcome,
        });
        let (member, proposer) =
            Member::start_with_proposer(runtime.handle(), config, stores, machine, &slot)?;
        members.insert(
            id,
            Started {
                member,
                proposer,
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

/// The round a shard was deciding while its member was demoted commits:
/// the member still leads, in the term the round was decided in.
#[test]
fn a_round_decided_before_a_demotion_and_handed_on_after_it_commits() -> TestResult {
    let root = Root::new();
    let members = three(&root)?;
    let first = serving(&members, None)?;
    let leader = members.get(&first).ok_or("no leader")?;
    let (sender, changed) = mpsc::channel();
    leader.member.change(
        (first, Role::Replica),
        Box::new(move |outcome| {
            let _sent = sender.send(outcome);
        }),
    );
    assert_eq!(changed.recv_timeout(WAIT)?, Ok(()));
    assert_eq!(leader.outcomes.recv_timeout(WAIT)?, Ok(()));
    // Leadership then goes to a voter.
    serving(&members, Some(first))?;
    for (_, started) in members {
        started.member.shutdown();
    }
    Ok(())
}
