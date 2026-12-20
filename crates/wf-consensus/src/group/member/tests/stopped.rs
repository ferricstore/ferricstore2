//! A member whose Raft core stopped by itself says why (ADR-046): `OpenRaft`
//! stops its core for good on a snapshot it fails to build, and the
//! member's node must not serve on as though it still took part.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use wf_ports::consensus::log::{
    Applied, Captured, CommittedProposal, ConsensusLog, ConsensusLogError, ReplicatedMachine,
    SnapshotSource, SnapshotStore,
};
use wf_storage::log::{EntryLog, GroupLogLimits};
use wf_storage::snapshot::files::group::GroupSnapshots;

use super::super::super::MAX_FRAME_BYTES;
use super::super::super::testing::{Root, TestResult, runtime};
use super::super::{ELECTION_TIMEOUT, Member, MemberConfig};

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

#[test]
fn a_member_whose_core_stopped_on_a_snapshot_it_failed_to_build_says_why() -> TestResult {
    let root = Root::new();
    let store = Arc::new(GroupSnapshots::open(&root.path().join("snapshots"))?);
    let log = Arc::new(EntryLog::open(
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
    };
    let stores: (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>) = (log as _, store as _);
    let runtime = runtime()?;
    let (member, _proposer) = Member::start(runtime.handle(), config, stores, Arc::new(Failing))?;
    assert_eq!(member.failed(), None, "the core runs");
    runtime.block_on(member.raft.trigger().snapshot())?;
    let deadline = Instant::now() + Duration::from_secs(10);
    let reason = loop {
        if let Some(reason) = member.failed() {
            break reason;
        }
        if Instant::now() > deadline {
            member.shutdown();
            return Err("the member did not say its core stopped".into());
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    member.shutdown();
    assert!(reason.contains(WHY), "{reason}");
    Ok(())
}
