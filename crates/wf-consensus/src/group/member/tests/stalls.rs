//! A leader's Raft core that stalls past the leader's lease (a slow disk,
//! a starved thread) while rounds are on their way to it: it took the next
//! write before the quorum's acknowledgments queued behind it and refused
//! it for the lease, though nothing had been written and the leader led
//! on, and the node stopped on a lost round (ADR-018).

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

use tokio::runtime::Runtime;
use wf_ports::consensus::log::{
    ConsensusLog, ConsensusLogError, Durable, Entry, EntryBytes, EntryId, ReadFailed, SnapshotStore,
};
use wf_storage::log::{EntryLog, GroupLogLimits};
use wf_storage::snapshot::files::group::GroupSnapshots;

use super::super::super::MAX_FRAME_BYTES;
use super::super::super::testing::{Machine, Root, TestResult, runtime};
use super::super::{ELECTION_TIMEOUT, Member, MemberConfig, Proposer};

/// How long a stall lasts: longer than a leader's lease
/// (`election_timeout_max`, a second).
const STALL: Duration = Duration::from_millis(1_300);

/// How long a round may take to commit here.
const WAIT: Duration = Duration::from_secs(30);

/// A member's log whose next append, once held, first stalls the thread
/// that appends (the member's Raft core) for [`STALL`].
struct Stalling {
    log: EntryLog,
    hold: AtomicBool,
    stalled: AtomicBool,
}

impl ConsensusLog for Stalling {
    fn bounds(&self) -> (Option<EntryId>, Option<EntryId>) {
        ConsensusLog::bounds(&self.log)
    }

    fn vote(&self) -> Option<Vec<u8>> {
        ConsensusLog::vote(&self.log)
    }

    fn save_vote(&self, vote: &[u8]) -> Result<(), ConsensusLogError> {
        ConsensusLog::save_vote(&self.log, vote)
    }

    fn voter(&self) -> bool {
        ConsensusLog::voter(&self.log)
    }

    fn save_voter(&self) -> Result<(), ConsensusLogError> {
        ConsensusLog::save_voter(&self.log)
    }

    fn append(&self, entries: Vec<Entry>, done: Durable) -> Result<(), ConsensusLogError> {
        if self.hold.swap(false, Ordering::SeqCst) {
            self.stalled.store(true, Ordering::SeqCst);
            std::thread::sleep(STALL);
        }
        ConsensusLog::append(&self.log, entries, done)
    }

    fn entries(&self, range: Range<u64>) -> Result<Vec<Entry>, ReadFailed> {
        ConsensusLog::entries(&self.log, range)
    }

    fn entries_budgeted(
        &self,
        range: Range<u64>,
        max_bytes: usize,
    ) -> Result<Vec<Entry>, ReadFailed> {
        ConsensusLog::entries_budgeted(&self.log, range, max_bytes)
    }

    fn entries_substituting(
        &self,
        range: Range<u64>,
        node: u64,
        stub: &EntryBytes,
    ) -> Result<Vec<Entry>, ReadFailed> {
        ConsensusLog::entries_substituting(&self.log, range, node, stub)
    }

    fn truncate_after(&self, after: Option<u64>) -> Result<(), ConsensusLogError> {
        ConsensusLog::truncate_after(&self.log, after)
    }

    fn purge(&self, upto: EntryId) -> Result<(), ConsensusLogError> {
        ConsensusLog::purge(&self.log, upto)
    }

    fn close(&self) {
        ConsensusLog::close(&self.log);
    }
}

/// A started member with its proposer, log and runtime.
struct Started {
    member: Member,
    proposer: Proposer,
    log: Arc<Stalling>,
    _runtime: Runtime,
}

/// Two voting members under `root`, each on its own runtime, and the one
/// that leads.
fn pair(root: &Root) -> TestResult<(BTreeMap<u64, Started>, u64)> {
    let listeners = [
        std::net::TcpListener::bind("127.0.0.1:0")?,
        std::net::TcpListener::bind("127.0.0.1:0")?,
    ];
    let mut peers = BTreeMap::new();
    for (id, listener) in (1..).zip(&listeners) {
        peers.insert(id, listener.local_addr()?.to_string());
    }
    let mut members = BTreeMap::new();
    for (id, listener) in (1..).zip(listeners) {
        // The store makes the root; the log makes only its own directory.
        let store = Arc::new(GroupSnapshots::open(
            &root.path().join(format!("snapshots{id}")),
        )?);
        let log = Arc::new(Stalling {
            log: EntryLog::open(
                &root.path().join(format!("log{id}")),
                GroupLogLimits::default(),
            )?,
            hold: AtomicBool::new(false),
            stalled: AtomicBool::new(false),
        });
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
        let stores: (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>) =
            (Arc::clone(&log) as _, store as _);
        let (member, proposer) =
            Member::start(runtime.handle(), config, stores, Arc::new(Machine))?;
        members.insert(
            id,
            Started {
                member,
                proposer,
                log,
                _runtime: runtime,
            },
        );
    }
    let until = Instant::now() + Duration::from_secs(20);
    while Instant::now() < until {
        let leader = members
            .iter()
            .find(|(id, started)| {
                started.member.leader() == Some(**id) && started.proposer.is_leading()
            })
            .map(|(id, _)| *id);
        if let Some(id) = leader {
            return Ok((members, id));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    Err("no leader".into())
}

/// Proposes `body` on lane 0; the receiver gets the round's outcome.
fn propose(proposer: &Proposer, body: &[u8]) -> Receiver<Result<(), String>> {
    let (sender, receiver) = mpsc::channel();
    proposer.propose(
        0,
        Some(body.to_vec()),
        Box::new(move |outcome| {
            let _sent = sender.send(outcome);
        }),
    );
    receiver
}

fn stop(members: BTreeMap<u64, Started>) {
    for (_, started) in members {
        started.member.shutdown();
    }
}

/// The core stalls writing a round, and the next round reaches it
/// meanwhile, a quorum having heard the leader just before: it now waits
/// for the core's answer to the first and for the quorum, and commits.
#[test]
fn a_round_that_reaches_a_stalled_core_commits() -> TestResult {
    let root = Root::new();
    let (members, leader) = pair(&root)?;
    let started = members.get(&leader).ok_or("no leader")?;
    assert_eq!(
        propose(&started.proposer, b"first").recv_timeout(WAIT)?,
        Ok(())
    );
    started.log.hold.store(true, Ordering::SeqCst);
    let second = propose(&started.proposer, b"second");
    while !started.log.stalled.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(1));
    }
    let third = propose(&started.proposer, b"third");
    assert_eq!(second.recv_timeout(WAIT)?, Ok(()));
    assert_eq!(third.recv_timeout(WAIT)?, Ok(()));
    stop(members);
    Ok(())
}

/// The core is busy past the lease when a round's write reaches it, a
/// quorum having heard the leader just before, and refuses the write for
/// the lease: nothing was written and nothing after it, so it is offered
/// again once a quorum heard the leader, and commits.
#[test]
fn a_round_refused_for_the_lease_alone_is_offered_again() -> TestResult {
    let root = Root::new();
    let (members, leader) = pair(&root)?;
    let started = members.get(&leader).ok_or("no leader")?;
    assert_eq!(
        propose(&started.proposer, b"first").recv_timeout(WAIT)?,
        Ok(())
    );
    // The core runs this before the round's write, which waits behind it.
    started.member.runtime.block_on(
        started
            .member
            .raft
            .external_request(|_| std::thread::sleep(STALL)),
    )?;
    let round = propose(&started.proposer, b"second");
    assert_eq!(round.recv_timeout(WAIT)?, Ok(()));
    stop(members);
    Ok(())
}
