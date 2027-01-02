//! What the watcher makes of what its member sees.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use openraft::impls::Vote;
use openraft::impls::leader_id_adv::LeaderId;
use openraft::metrics::RaftServerMetrics;
use openraft::type_config::TypeConfigExt;
use openraft::type_config::alias::{VoteOf, WatchSenderOf};
use openraft::type_config::async_runtime::watch::WatchSender;
use openraft::{LogId, Membership, ServerState, StoredMembership};
use tokio::sync::Notify;
use wf_ports::consensus::log::{
    Applied, Captured, CommittedProposal, ReplicatedMachine, SnapshotSource,
};

use super::{Due, demotes, due, watch};
use crate::group::Config;
use crate::group::machine::Leading;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[derive(Default)]
struct CountingDemote {
    count: AtomicUsize,
    demoted: Notify,
}

impl ReplicatedMachine for CountingDemote {
    fn apply(&self, _proposals: Vec<CommittedProposal>, done: Applied) {
        done(Ok(()));
    }
    fn promote(&self, done: Applied) {
        done(Ok(()));
    }
    fn demote(&self) {
        self.count.fetch_add(1, Ordering::SeqCst);
        self.demoted.notify_waiters();
    }
    fn snapshot(&self, _done: Captured) -> bool {
        false
    }
    fn install(&self, _snapshot: Box<dyn SnapshotSource>, done: Applied) {
        done(Ok(()));
    }
}

fn server_metrics(
    id: u64,
    vote: VoteOf<Config>,
    state: ServerState,
    current_leader: Option<u64>,
    voters: &[u64],
) -> TestResult<RaftServerMetrics<Config>> {
    let voter_set: BTreeSet<u64> = voters.iter().copied().collect();
    let mut nodes = voter_set.clone();
    nodes.insert(id);
    let membership = Arc::new(StoredMembership::new(
        None,
        Membership::new(vec![voter_set], nodes)?,
    ));
    Ok(RaftServerMetrics {
        id,
        vote,
        state,
        current_leader,
        last_leader_contact: None,
        membership_config: Arc::clone(&membership),
        committed_membership_config: membership,
    })
}

fn leader_metrics(id: u64) -> TestResult<RaftServerMetrics<Config>> {
    server_metrics(
        id,
        Vote::new_committed(3, id),
        ServerState::Leader,
        Some(id),
        &[id],
    )
}

type WatchHarness = (
    Arc<CountingDemote>,
    Arc<AtomicU64>,
    WatchSenderOf<Config, RaftServerMetrics<Config>>,
    tokio::task::JoinHandle<()>,
);

fn spawn_watch(id: u64, term: u64, initial: RaftServerMetrics<Config>) -> WatchHarness {
    let machine = Arc::new(CountingDemote::default());
    let leading = Leading::of(Arc::clone(&machine) as _);
    let leader_term = leading.term();
    leader_term.store(term, Ordering::Release);
    let (tx, rx) = Config::watch_channel(initial);
    let task = tokio::spawn(watch(rx, id, leading));
    (machine, leader_term, tx, task)
}

#[test]
fn fatal_storage_error_or_closed_metrics_demotes_a_leader() -> TestResult {
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        let mut metrics = leader_metrics(1)?;
        let (machine, leader_term, tx, task) = spawn_watch(1, 3, metrics.clone());
        let notified = machine.demoted.notified();
        metrics.state = ServerState::Shutdown;
        tx.send(metrics)?;
        tokio::time::timeout(Duration::from_secs(2), notified).await?;
        assert!(
            machine.count.load(Ordering::SeqCst) >= 1,
            "shutdown with current_leader still set must demote"
        );
        assert_eq!(leader_term.load(Ordering::Acquire), 0);
        drop(tx);
        task.await?;
        Ok(())
    })
}

#[test]
fn dropping_metrics_channel_while_leading_demotes() -> TestResult {
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        let (machine, leader_term, tx, task) = spawn_watch(1, 3, leader_metrics(1)?);
        drop(tx);
        task.await?;
        assert!(
            machine.count.load(Ordering::SeqCst) >= 1,
            "dropped metrics channel must demote"
        );
        assert_eq!(leader_term.load(Ordering::Acquire), 0);
        Ok(())
    })
}

#[test]
fn a_term_is_cleared_once_it_is_over_or_the_core_stopped() {
    let term = AtomicU64::new(5);
    assert!(!demotes(&term, Due::Over(4)));
    assert!(!demotes(&term, Due::Nothing));
    assert_eq!(term.load(Ordering::Acquire), 5);
    assert!(demotes(&term, Due::Over(5)));
    assert_eq!(term.load(Ordering::Acquire), 0);
    assert!(!demotes(&term, Due::Over(5)));
    term.store(6, Ordering::Release);
    assert!(demotes(&term, Due::Stopped));
    assert_eq!(term.load(Ordering::Acquire), 0);
    assert!(demotes(&term, Due::Stopped));
}

async fn settle() {
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
}

fn committed2(
    term: u64,
    leader: u64,
    state: ServerState,
    voters: &[u64],
) -> TestResult<RaftServerMetrics<Config>> {
    server_metrics(
        2,
        Vote::new_committed(term, leader),
        state,
        Some(leader),
        voters,
    )
}

/// What `seen` owes a machine promoted in `initial`, whether it is
/// demoted, and the term it keeps.
fn owes(seen: &RaftServerMetrics<Config>, initial: u64) -> (Due, bool, u64) {
    let owed = due(seen, 2);
    let term = AtomicU64::new(initial);
    let demoted = demotes(&term, owed);
    (owed, demoted, term.load(Ordering::Acquire))
}

#[test]
fn what_a_member_sees_decides_what_its_machine_is_owed() -> TestResult {
    let all = &[1, 2, 3];
    // It leads as a voter.
    let s = committed2(5, 2, ServerState::Leader, all)?;
    assert_eq!(owes(&s, 5), (Due::Nothing, false, 5));
    // Candidate in term 5: it may still win it.
    let s = server_metrics(2, Vote::new(5, 2), ServerState::Candidate, None, all)?;
    assert_eq!(owes(&s, 5), (Due::Over(4), false, 5));
    // Follower of a lower node id in term 5: it may still win it.
    let s = committed2(5, 1, ServerState::Follower, all)?;
    assert_eq!(owes(&s, 5), (Due::Over(4), false, 5));
    // A wake from term 4 says nothing of a machine promoted in 5.
    let s = committed2(4, 3, ServerState::Follower, all)?;
    assert_eq!(owes(&s, 5), (Due::Over(4), false, 5));
    // A higher node id's vote in term 5 ends it.
    let s = server_metrics(2, Vote::new(5, 3), ServerState::Follower, None, all)?;
    assert_eq!(owes(&s, 5), (Due::Over(5), true, 0));
    // Leading without a vote demotes the machine but keeps its term, so
    // the rounds its shards were deciding are still proposed.
    let s = committed2(5, 2, ServerState::Leader, &[1, 3])?;
    assert_eq!(owes(&s, 5), (Due::Quiet(5), true, 5));
    // Looked at late, in term 7, that says nothing of the machine: it votes
    // again since and leads.
    assert_eq!(owes(&s, 7), (Due::Quiet(5), false, 7));
    // Its disk may not have saved the vote of the term it leads in. What took
    // its vote away is from that term: only its own leader changes what it is.
    let mut s = committed2(4, 2, ServerState::Leader, &[1, 3])?;
    let leader = LeaderId {
        term: 5,
        node_id: 2,
    };
    let members = s.membership_config.membership().clone();
    s.membership_config = Arc::new(StoredMembership::new(Some(LogId::new(leader, 9)), members));
    assert_eq!(owes(&s, 5), (Due::Quiet(5), true, 5));
    assert_eq!(owes(&s, 6), (Due::Quiet(5), false, 6));
    // Shutdown demotes it regardless of its term.
    let s = committed2(3, 2, ServerState::Shutdown, all)?;
    assert_eq!(owes(&s, 9), (Due::Stopped, true, 0));
    Ok(())
}

#[test]
fn watch_preserves_promoted_leader_across_stale_and_same_term_wakes() -> TestResult {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let all = &[1, 2, 3];
        let initial = server_metrics(2, Vote::new(5, 2), ServerState::Candidate, None, all)?;
        let (machine, leader_term, tx, task) = spawn_watch(2, 5, initial);
        settle().await;
        assert_eq!(leader_term.load(Ordering::Acquire), 5);
        assert_eq!(machine.count.load(Ordering::SeqCst), 0);

        // Follower of lower node_id in same term and older-term wake must not demote.
        tx.send(committed2(5, 1, ServerState::Follower, all)?)?;
        settle().await;
        tx.send(committed2(4, 3, ServerState::Follower, all)?)?;
        settle().await;
        assert_eq!(leader_term.load(Ordering::Acquire), 5);
        assert_eq!(machine.count.load(Ordering::SeqCst), 0);

        // Higher node_id vote in term 5 clears leader_term and demotes once.
        let notified = machine.demoted.notified();
        let higher = server_metrics(2, Vote::new(5, 3), ServerState::Follower, None, all)?;
        tx.send(higher)?;
        tokio::time::timeout(Duration::from_secs(2), notified).await?;
        assert_eq!(leader_term.load(Ordering::Acquire), 0);
        assert_eq!(machine.count.load(Ordering::SeqCst), 1);
        drop(tx);
        task.await?;
        Ok(())
    })
}
