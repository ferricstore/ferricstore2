//! A member whose Raft core stopped by itself says why (ADR-046): `OpenRaft`
//! stops its core for good on a snapshot it fails to build, and a core that
//! panics ends without a report. The member's node must not serve on as
//! though it still took part.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tokio::runtime::Runtime;
use wf_ports::consensus::log::{
    Applied, Captured, CommittedProposal, ConsensusLog, ConsensusLogError, Durable, Entry, EntryId,
    ReadFailed, ReplicatedMachine, SnapshotSource,
};
use wf_storage::log::{EntryLog, GroupLogLimits};
use wf_storage::snapshot::files::group::GroupSnapshots;

use super::super::super::MAX_FRAME_BYTES;
use super::super::super::testing::{Root, TestResult, runtime};
use super::super::{ELECTION_TIMEOUT, Member, MemberConfig, Proposer};

/// Why every capture of [`Failing`] fails.
const WHY: &str = "a snapshot part an earlier snapshot wrote is gone";

/// A machine whose every capture fails.
struct Failing;

impl ReplicatedMachine for Failing {
    fn apply(&self, _proposals: Vec<CommittedProposal>, done: Applied) {
        done(Ok(()));
    }

    fn promote(&self, done: Applied) {
        done(Ok(()));
    }

    fn demote(&self) {}

    fn snapshot(&self, done: Captured) -> bool {
        done(Err(ConsensusLogError::new(WHY.to_owned())));
        true
    }

    fn install(&self, _snapshot: Box<dyn SnapshotSource>, done: Applied) {
        done(Ok(()));
    }
}

/// A member's log whose appends, once told to, unwind through the thread
/// that appends: the member's Raft core panics.
struct Panicking {
    log: EntryLog,
    panics: Arc<AtomicBool>,
}

impl ConsensusLog for Panicking {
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
        if self.panics.load(Ordering::SeqCst) {
            std::panic::resume_unwind(Box::new("the log panics"));
        }
        ConsensusLog::append(&self.log, entries, done)
    }

    fn entries(&self, range: Range<u64>) -> Result<Vec<Entry>, ReadFailed> {
        ConsensusLog::entries(&self.log, range)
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

/// A group of one under `root`, over the log `wrap` makes of its own, and
/// what it proposes with.
fn alone(
    root: &Root,
    wrap: impl FnOnce(EntryLog) -> Arc<dyn ConsensusLog>,
) -> TestResult<(Member, Proposer, Runtime)> {
    // The store makes the root; the log makes only its own directory.
    let store = Arc::new(GroupSnapshots::open(&root.path().join("snapshots"))?);
    let log = wrap(EntryLog::open(
        &root.path().join("log"),
        GroupLogLimits::default(),
    )?);
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let config = MemberConfig {
        id: 1,
        peers: BTreeMap::from([(1, listener.local_addr()?.to_string())]),
        voter: true,
        listener,
        snapshot_every: 0,
        keep_logs: 10,
        max_frame_bytes: MAX_FRAME_BYTES,
        election_timeout: ELECTION_TIMEOUT,
        reserves: Arc::new(wf_ports::consensus::reserves::Ample),
    };
    let runtime = runtime()?;
    let (member, proposer) = Member::start(
        runtime.handle(),
        config,
        (log, store as _),
        Arc::new(Failing),
    )?;
    if let Some(reason) = member.failed() {
        return Err(format!("the core stopped as it started: {reason}").into());
    }
    Ok((member, proposer, runtime))
}

/// Why `member`'s core stopped, once the member says so; stops the member.
fn why(member: Member) -> TestResult<String> {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut reason = member.failed();
    while reason.is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
        reason = member.failed();
    }
    member.shutdown();
    reason.ok_or_else(|| "the member did not say its core stopped".into())
}

#[test]
fn a_member_whose_core_stopped_on_a_snapshot_it_failed_to_build_says_why() -> TestResult {
    let root = Root::new();
    let (member, _proposer, runtime) = alone(&root, |log| Arc::new(log))?;
    runtime.block_on(member.raft.trigger().snapshot())?;
    let reason = why(member)?;
    assert!(reason.contains(WHY), "{reason}");
    Ok(())
}

#[test]
fn a_member_whose_core_panicked_says_so() -> TestResult {
    let root = Root::new();
    let panics = Arc::new(AtomicBool::new(false));
    let told = Arc::clone(&panics);
    let (member, _proposer, runtime) =
        alone(&root, |log| Arc::new(Panicking { log, panics: told }))?;
    panics.store(true, Ordering::SeqCst);
    // A new term's first append reaches the log, unless the first term's
    // did already and the core is gone.
    let _sent = runtime.block_on(member.raft.trigger().elect(false));
    let reason = why(member)?;
    assert!(reason.contains("panicked"), "{reason}");
    Ok(())
}
