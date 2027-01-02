use openraft::type_config::TypeConfigExt;
use openraft::type_config::async_runtime::watch::WatchSender;
use std::collections::BTreeMap;
use std::sync::Arc;

use wf_ports::consensus::log::{ConsensusLog, SnapshotStore};
use wf_storage::log::{EntryLog, GroupLogLimits};
use wf_storage::snapshot::files::group::GroupSnapshots;

use super::super::MAX_FRAME_BYTES;
use super::super::machine::Leading;
use super::super::proposer::Proposer;
use super::super::testing::{Machine, Root, TestResult, runtime};
use super::snapshots::due;
use super::{ELECTION_TIMEOUT, Member, MemberConfig, raft_config, watch};

mod demoted;
mod levels;
mod stalls;
mod stopped;

/// A member takes its next snapshot once it applied `every` entries past
/// its newest, not before.
#[test]
fn a_snapshot_is_due_every_so_many_applied_entries() {
    assert!(!due(19, 0, 20));
    assert!(due(20, 0, 20));
    assert!(due(25, 0, 20));
    assert!(!due(39, 20, 20));
    assert!(due(40, 20, 20));
    // A snapshot past the applied entries (installed from the leader) is
    // not followed by another at once.
    assert!(!due(10, 30, 20));
}

/// A leader sends a member up to 4,096 entries a request: with `OpenRaft`'s
/// 300, a group's commits waited for 300 entries a round trip, half the
/// rate the SDK benchmark reaches (ADR-018, 3 Dec).
#[test]
fn a_leader_sends_a_member_up_to_4096_entries_a_request() -> TestResult {
    assert_eq!(
        raft_config(1_000, ELECTION_TIMEOUT, true)?.max_payload_entries,
        4_096
    );
    Ok(())
}

/// Reads confirm leadership with a quorum (`ReadPolicy::ReadIndex`), not a
/// clock lease: a lease read is only as safe as the bound on clock drift and
/// on pauses the leader does not see (ADR-018), so it stays off until it is
/// chosen.
#[test]
fn reads_confirm_leadership_with_a_quorum_not_a_lease() -> TestResult {
    assert_ne!(
        raft_config(1_000, ELECTION_TIMEOUT, true)?.enable_local_lease_read,
        Some(true)
    );
    assert_eq!(
        format!("{:?}", super::super::reads::read_option()),
        format!(
            "{:?}",
            openraft::LinearizerOption::from(openraft::ReadPolicy::ReadIndex)
        ),
    );
    Ok(())
}

/// A stopped member's log and snapshot store take no more changes, so its
/// work still running (a vote waiting on its disk) changes nothing more
/// there for whatever opens them next.
#[test]
fn a_stopped_member_s_log_and_snapshot_store_take_no_more_changes() -> TestResult {
    let root = Root::new();
    // The store makes the root; the log makes only its own directory.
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
        reserves: Arc::new(wf_ports::consensus::reserves::Ample),
    };
    let stores: (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>) =
        (Arc::clone(&log) as _, Arc::clone(&store) as _);
    let runtime = runtime()?;
    let (member, _proposer) = Member::start(runtime.handle(), config, stores, Arc::new(Machine))?;
    member.shutdown();
    assert!(log.save_vote(b"vote").is_err());
    assert!(store.create(1).is_err());
    Ok(())
}

/// A machine that counts its demotions.
#[derive(Default)]
struct Counted {
    demoted: std::sync::atomic::AtomicUsize,
}

impl wf_ports::consensus::log::ReplicatedMachine for Counted {
    fn apply(
        &self,
        _proposals: Vec<wf_ports::consensus::log::CommittedProposal>,
        done: wf_ports::consensus::log::Applied,
    ) {
        done(Ok(()));
    }

    fn promote(&self, done: wf_ports::consensus::log::Applied) {
        done(Ok(()));
    }

    fn demote(&self) {
        self.demoted
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    fn snapshot(&self, _done: wf_ports::consensus::log::Captured) -> bool {
        false
    }

    fn install(
        &self,
        _snapshot: Box<dyn wf_ports::consensus::log::SnapshotSource>,
        done: wf_ports::consensus::log::Applied,
    ) {
        done(Ok(()));
    }
}

/// A member that does not lead keeps its machine demoted, whatever it saw
/// before: a leadership too brief for the watcher to see still ends
/// demoted, since the machine may have been promoted meanwhile.
#[test]
fn a_member_that_does_not_lead_keeps_its_machine_demoted() -> TestResult {
    let mut metrics = openraft::metrics::RaftServerMetrics::<super::super::Config> {
        id: 1,
        vote: openraft::impls::Vote::new(1, 2),
        state: openraft::ServerState::Follower,
        current_leader: Some(2),
        last_leader_contact: None,
        membership_config: Arc::new(openraft::StoredMembership::default()),
        committed_membership_config: Arc::new(openraft::StoredMembership::default()),
    };
    let (publish, watched) =
        <super::super::Config as TypeConfigExt>::watch_channel(metrics.clone());
    let machine = Arc::new(Counted::default());
    let leading = Leading::of(Arc::clone(&machine) as _);
    let leader_term = leading.term();
    leader_term.store(1, std::sync::atomic::Ordering::Release);
    let runtime = runtime()?;
    let watching = runtime.spawn(watch::watch(watched, 1, leading));
    let demoted = |at_least: usize| -> bool {
        let until = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < until {
            if machine.demoted.load(std::sync::atomic::Ordering::SeqCst) >= at_least {
                return true;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        false
    };
    assert!(demoted(1), "a member another leads is demoted");
    assert_eq!(leader_term.load(std::sync::atomic::Ordering::Acquire), 0);
    // Simulate a brief unseen leadership in term 2 superseded by member 3.
    leader_term.store(2, std::sync::atomic::Ordering::Release);
    metrics.current_leader = Some(3);
    metrics.vote = openraft::impls::Vote::new(2, 3);
    publish.send(metrics)?;
    assert!(demoted(2), "and again when it learns of a new leader");
    assert_eq!(leader_term.load(std::sync::atomic::Ordering::Acquire), 0);
    watching.abort();
    Ok(())
}

/// Member 1 of a group whose member 2 never answers, so the group never
/// forms and 1 never leads; its rounds are lost.
fn never_leading(root: &Root) -> TestResult<(tokio::runtime::Runtime, Member, Proposer)> {
    let store = Arc::new(GroupSnapshots::open(&root.path().join("snapshots"))?);
    let log = Arc::new(EntryLog::open(
        &root.path().join("log"),
        GroupLogLimits::default(),
    )?);
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let config = MemberConfig {
        id: 1,
        peers: BTreeMap::from([
            (1, listener.local_addr()?.to_string()),
            (2, "127.0.0.1:1".to_owned()),
        ]),
        voter: true,
        listener,
        snapshot_every: 0,
        keep_logs: 10,
        max_frame_bytes: MAX_FRAME_BYTES,
        election_timeout: ELECTION_TIMEOUT,
        reserves: Arc::new(wf_ports::consensus::reserves::Ample),
    };
    let stores: (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>) = (log as _, store as _);
    let runtime = runtime()?;
    let (member, proposer) = Member::start(runtime.handle(), config, stores, Arc::new(Machine))?;
    Ok((runtime, member, proposer))
}

/// Proposes `body` (none for a round without changes) on `lane`; the
/// receiver gets the round's outcome.
fn proposed(
    proposer: &Proposer,
    lane: u16,
    body: Option<&[u8]>,
) -> std::sync::mpsc::Receiver<Result<(), String>> {
    let (sender, receiver) = std::sync::mpsc::channel();
    proposer.propose(
        lane,
        body.map(<[u8]>::to_vec),
        Box::new(move |outcome| {
            let _sent = sender.send(outcome);
        }),
    );
    receiver
}

/// A round proposed on a member that does not lead is lost, and says why:
/// a node stopped by a lost round names it (ADR-018).
#[test]
fn a_round_a_member_that_does_not_lead_proposes_is_lost_with_its_reason() -> TestResult {
    let root = Root::new();
    let (_runtime, member, proposer) = never_leading(&root)?;
    let outcome = proposed(&proposer, 0, Some(b"a round"))
        .recv_timeout(std::time::Duration::from_secs(10))?;
    member.shutdown();
    let reason = outcome.err().ok_or("the round was not lost")?;
    // OpenRaft's refusal names the leader to ask instead (none known here)
    // and why: this member does not lead.
    assert!(reason.contains("forward request to"), "{reason}");
    assert!(reason.ends_with("(NotLeader)"), "{reason}");
    Ok(())
}

/// A round lost on a lane loses the rounds after it on that lane, one
/// without changes too: each was decided on its shard's state with the
/// lost round's changes, so a read it answers may hold them (ADR-018).
/// A round on another lane never saw them and stands.
#[test]
fn a_round_after_a_lost_round_on_its_lane_is_lost_too() -> TestResult {
    let root = Root::new();
    let (_runtime, member, proposer) = never_leading(&root)?;
    let lost = proposed(&proposer, 0, Some(b"a round"));
    let after = proposed(&proposer, 0, None);
    let elsewhere = proposed(&proposer, 1, None);
    let wait = std::time::Duration::from_secs(10);
    let (lost, after, elsewhere) = (
        lost.recv_timeout(wait)?,
        after.recv_timeout(wait)?,
        elsewhere.recv_timeout(wait)?,
    );
    member.shutdown();
    assert!(lost.is_err(), "the first round stood: {lost:?}");
    let reason = after.err().ok_or("the round after the lost one stood")?;
    assert!(reason.contains("forward request to"), "{reason}");
    assert_eq!(elsewhere, Ok(()));
    Ok(())
}

/// Starts member `id` of the group `peers` lists on `listener`, a voter
/// or a replica, over fresh stores under `root`.
fn started(
    runtime: &tokio::runtime::Runtime,
    root: &Root,
    (id, voter): (u64, bool),
    (peers, listener): (&BTreeMap<u64, String>, std::net::TcpListener),
) -> TestResult<(Member, super::super::proposer::Proposer)> {
    let store = Arc::new(GroupSnapshots::open(
        &root.path().join(format!("snapshots-{id}")),
    )?);
    let log = Arc::new(EntryLog::open(
        &root.path().join(format!("log-{id}")),
        GroupLogLimits::default(),
    )?);
    let config = MemberConfig {
        id,
        peers: peers.clone(),
        voter,
        listener,
        snapshot_every: 0,
        keep_logs: 10,
        max_frame_bytes: MAX_FRAME_BYTES,
        election_timeout: ELECTION_TIMEOUT,
        reserves: Arc::new(wf_ports::consensus::reserves::Ample),
    };
    let stores: (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>) = (log as _, store as _);
    Ok(Member::start(
        runtime.handle(),
        config,
        stores,
        Arc::new(Machine),
    )?)
}

/// A leader handing leadership on still sees itself leading, and its Raft
/// refuses the change as led elsewhere: the member asks again, as when the
/// leader it asked stopped leading, rather than answer that the leader
/// changed. Here the hand-off, to no member, lapses within an election
/// timeout and the only voter leads again and makes the change.
#[test]
fn a_change_asked_of_a_leader_handing_on_is_made_once_a_member_leads() -> TestResult {
    use super::super::roles::{Role, held};
    use openraft::type_config::async_runtime::watch::WatchReceiver;

    let root = Root::new();
    let runtime = runtime()?;
    let listeners = [
        std::net::TcpListener::bind("127.0.0.1:0")?,
        std::net::TcpListener::bind("127.0.0.1:0")?,
    ];
    let peers = BTreeMap::from([
        (1, listeners[0].local_addr()?.to_string()),
        (2, listeners[1].local_addr()?.to_string()),
    ]);
    let [first, second] = listeners;
    let (voter, _voter_proposer) = started(&runtime, &root, (1, true), (&peers, first))?;
    let (replica, _replica_proposer) = started(&runtime, &root, (2, false), (&peers, second))?;
    let formed = || {
        let metrics = voter.raft.metrics();
        let metrics = metrics.borrow_watched();
        metrics.current_leader == Some(1)
            && held(&metrics, 2) == Some(Role::Replica)
            && metrics.committed_membership_config == metrics.membership_config
    };
    let until = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while !formed() {
        if std::time::Instant::now() > until {
            return Err("member 1 never led with member 2 added".into());
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    runtime.block_on(voter.raft.trigger().transfer_leader(9))?;
    assert_eq!(voter.leader(), Some(1), "it still sees itself leading");
    let (sender, receiver) = std::sync::mpsc::channel();
    voter.change(
        (2, Role::Voter),
        Box::new(move |outcome| {
            let _sent = sender.send(outcome);
        }),
    );
    let outcome = receiver.recv_timeout(std::time::Duration::from_secs(10))?;
    replica.shutdown();
    voter.shutdown();
    assert_eq!(outcome, Ok(()));
    Ok(())
}
