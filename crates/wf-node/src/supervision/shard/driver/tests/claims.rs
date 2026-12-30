//! A claim that took nothing is answered without the disk; what else it did,
//! and what its round did before it, still counts (ADR-065).

use std::sync::atomic::Ordering;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use wf_application::commands::flow::{self, Term};
use wf_application::commands::queue::{
    ClaimFlows, ClaimGovernance, ClaimedFlow, PackedClaimedFlows, Partition, ServiceError,
};
use wf_storage::log::GroupLogLimits;

use super::super::super::super::completer::Completion;
use super::super::super::Request;
use super::super::super::inbox::{ShardInbox, ShardSender};
use super::super::run;
use super::{LIMIT, PAYLOAD, TestRequest, TestResult, links, opened, request};

/// A claim of up to ten Flows of `flow_type` in partition `p`, packed or not;
/// it tells `told` how many it took.
fn claiming(
    flow_type: &str,
    packed: bool,
    told: impl FnOnce(Option<usize>) + Send + 'static,
) -> Request {
    let request = Arc::new(ClaimFlows {
        flow_type: flow_type.as_bytes().to_vec(),
        states: vec![b"queued".to_vec()],
        worker: b"w".to_vec(),
        lease_ms: 30_000,
        limit: 10,
        priority: None,
        partitions: None,
        any_partition: false,
        prefer: None,
        reclaim: None,
        block_ms: None,
        cancellation: None,
        now_ms: None,
        records: None,
        governance: ClaimGovernance::default(),
    });
    let partitions: Option<Arc<[Partition]>> =
        Some(Arc::from(vec![Partition::Named(b"p".to_vec())]));
    let (limit, credits) = (10, None);
    if packed {
        let done = Box::new(move |claimed: Result<PackedClaimedFlows, ServiceError>| {
            told(claimed.ok().map(|flows| flows.len()));
        });
        Request::ClaimPacked {
            request,
            limit,
            partitions,
            credits,
            done,
        }
    } else {
        let done = Box::new(move |claimed: Result<Vec<ClaimedFlow>, ServiceError>| {
            told(claimed.ok().map(|flows| flows.len()));
        });
        Request::Claim {
            request,
            limit,
            partitions,
            credits,
            done,
        }
    }
}

/// [`claiming`], sending how many it took to `taken`.
fn claim(flow_type: &str, packed: bool, taken: &mpsc::Sender<Option<usize>>) -> Request {
    let taken = taken.clone();
    claiming(flow_type, packed, move |took| {
        let _sent = taken.send(took);
    })
}

/// A worker that finds nothing is told at once: what it was told promises
/// nothing, so it does not wait for a disk that others' changes keep busy.
#[test]
fn a_claim_that_finds_nothing_does_not_wait_for_the_disk() -> TestResult {
    let directory = std::env::temp_dir().join(format!("wf-claim-none-{}", std::process::id()));
    let (state, log) = opened(&directory, GroupLogLimits::default())?;
    let (completions, rounds) = mpsc::channel();
    let links = links(log, completions, 100 * PAYLOAD);
    let inbox = ShardInbox::new();
    let sender = ShardSender::new(Arc::clone(&inbox));
    let (answers, answered) = mpsc::channel();
    let (taken, claims) = mpsc::channel();
    let shard = std::thread::spawn(move || run(state, &inbox, &links));
    for packed in [false, true] {
        let n = usize::from(packed);
        assert!(sender.push(request(n, true, &answers)?, false).is_ok());
        assert!(sender.push(claim("other", packed, &taken), false).is_ok());
        // Nothing here finishes a round, as if the disk had not answered.
        assert_eq!(claims.recv_timeout(Duration::from_secs(3)), Ok(Some(0)));
        // One that takes a Flow is told once the disk has it.
        assert!(sender.push(claim("jobs", packed, &taken), false).is_ok());
        assert!(claims.recv_timeout(Duration::from_millis(200)).is_err());
        assert_eq!(finished(&rounds, &claims), Ok(Some(1)));
        assert_eq!(answered.recv_timeout(LIMIT)?, (n, true));
    }
    drop(sender);
    assert!(shard.join().is_ok());
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

/// Finishes the rounds that end until `claims` tells what a claim took.
fn finished(
    rounds: &mpsc::Receiver<Completion>,
    claims: &mpsc::Receiver<Option<usize>>,
) -> Result<Option<usize>, &'static str> {
    let until = Instant::now() + LIMIT;
    while Instant::now() < until {
        if let Ok(round) = rounds.recv_timeout(Duration::from_millis(20)) {
            let finishes = round.finishes.into_iter();
            finishes.for_each(|finish| finish.call(Ok(())));
        }
        if let Some(took) = claims.try_iter().next() {
            return Ok(took);
        }
    }
    Err("no claim was told")
}

/// Creates Flow `n`, which has to finish within a millisecond.
fn hurried(n: usize) -> TestRequest {
    let options = Term::Map(vec![
        (b"id".to_vec(), Term::text(&format!("f{n}"))),
        (b"partition_key".to_vec(), Term::text("p")),
        (b"type".to_vec(), Term::text("jobs")),
        (b"max_active_ms".to_vec(), Term::Int(1)),
    ]);
    Ok(Request::Flow {
        command: Box::new(flow::parse("FLOW.CREATE", &options)?),
        partition: Partition::Named(b"p".to_vec()),
        done: Box::new(drop),
    })
}

/// A claim may find only Flows that ran out of time, and fails them: it took
/// none, but what it changed has to be on the disk before its answer.
#[test]
fn a_claim_that_failed_a_flow_waits_for_the_disk() -> TestResult {
    let directory = std::env::temp_dir().join(format!("wf-claim-late-{}", std::process::id()));
    let (state, log) = opened(&directory, GroupLogLimits::default())?;
    let (completions, rounds) = mpsc::channel();
    let links = links(log, completions, 100 * PAYLOAD);
    let summary = Arc::clone(&links.summary);
    let inbox = ShardInbox::new();
    let sender = ShardSender::new(Arc::clone(&inbox));
    let (taken, claims) = mpsc::channel();
    let shard = std::thread::spawn(move || run(state, &inbox, &links));
    for packed in [false, true] {
        assert!(sender.push(hurried(usize::from(packed))?, false).is_ok());
        let until = Instant::now() + LIMIT;
        while summary.ready.load(Ordering::Relaxed) == 0 && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
        // Its millisecond is over.
        std::thread::sleep(Duration::from_millis(5));
        assert!(sender.push(claim("jobs", packed, &taken), false).is_ok());
        let early = claims.recv_timeout(Duration::from_millis(300));
        assert!(early.is_err(), "told {early:?} before the disk, {packed}");
        assert_eq!(finished(&rounds, &claims), Ok(Some(0)));
        assert_eq!(summary.ready.load(Ordering::Relaxed), 0);
    }
    drop(sender);
    assert!(shard.join().is_ok());
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

/// Who is told that there is nothing may look at once at what the shards hold
/// and wait by it, so the answer comes after what its round changed is told.
#[test]
fn a_claim_that_finds_nothing_is_told_after_what_its_round_changed() -> TestResult {
    for packed in [false, true] {
        let name = format!("wf-claim-seen-{}-{packed}", std::process::id());
        let directory = std::env::temp_dir().join(name);
        let (state, log) = opened(&directory, GroupLogLimits::default())?;
        let (completions, rounds) = mpsc::channel();
        let links = links(log, completions, 100 * PAYLOAD);
        let summary = Arc::clone(&links.summary);
        let inbox = ShardInbox::new();
        let sender = ShardSender::new(Arc::clone(&inbox));
        let (taken, claims) = mpsc::channel();
        let (seen, looks) = mpsc::channel();
        // All three are in one round: the shard starts after them.
        let create = request(0, true, &mpsc::channel().0)?;
        assert!(sender.push(create, false).is_ok());
        assert!(sender.push(claim("jobs", packed, &taken), false).is_ok());
        let look = claiming("other", packed, move |took| {
            let leased = summary.leased.load(Ordering::Relaxed);
            let _sent = seen.send((took, leased));
        });
        assert!(sender.push(look, false).is_ok());
        let shard = std::thread::spawn(move || run(state, &inbox, &links));
        assert_eq!(looks.recv_timeout(LIMIT), Ok((Some(0), 1)), "{packed}");
        assert!(claims.try_iter().next().is_none());
        assert_eq!(finished(&rounds, &claims), Ok(Some(1)));
        drop(sender);
        assert!(shard.join().is_ok());
        std::fs::remove_dir_all(directory)?;
    }
    Ok(())
}
