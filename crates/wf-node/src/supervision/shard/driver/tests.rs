//! A round ends once its changes take its share of what may wait for the log;
//! the requests it had no room for are the first of the next one (ADR-055).

use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use wf_application::commands::flow::{self, Term};
use wf_application::commands::queue::{
    ClaimFlows, ClaimGovernance, ClaimedFlow, PackedClaimedFlows, Partition, ServiceError,
};
use wf_storage::cold::{ColdQueue, ColdStore};
use wf_storage::log::{DirectoryStorage, GroupLog, GroupLogError, GroupLogLimits};

use super::super::super::completer::Completion;
use super::super::super::waiters::Waiters;
use super::super::inbox::{ShardInbox, ShardSender};
use super::super::role::Role;
use super::super::sink::Sink;
use super::super::state::ShardState;
use super::super::state::tally::Counted;
use super::super::{Links, Request};
use super::{ShardSummary, run};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const PAYLOAD: usize = 100_000;
const LIMIT: Duration = Duration::from_secs(20);

fn links(log: GroupLog, completions: mpsc::Sender<Completion>, round_bytes: usize) -> Links {
    Links {
        index: 0,
        sink: Sink::Local {
            log: Arc::new(log),
            completions: Arc::from(vec![completions]),
            completed_seqs: Arc::from(Vec::new()),
            max_append_bytes: 32 * 1024 * 1024,
        },
        round_bytes,
        pressure: Arc::default(),
        role: Role::single(),
        summary: Arc::new(ShardSummary::new(
            0,
            0,
            u64::MAX,
            [0; 3],
            ([[0; 4]; 3], [0; 4]),
        )),
        counted: Arc::new(Counted::default()),
        waiters: Waiters::new(mpsc::channel().0, 1),
        release: Arc::new(|_| ()),
        wake: Arc::new(|_| ()),
        renew: Arc::new(|_, _, _, _| ()),
    }
}

/// Creates Flow `n`, or reads it when `payload` is none.
fn request(n: usize, create: bool, answers: &mpsc::Sender<(usize, bool)>) -> TestRequest {
    let mut options = vec![
        (b"id".to_vec(), Term::text(&format!("f{n}"))),
        (b"partition_key".to_vec(), Term::text("p")),
    ];
    if create {
        options.push((b"type".to_vec(), Term::text("jobs")));
        options.push((b"payload".to_vec(), Term::Bin(vec![b'x'; PAYLOAD])));
    }
    let name = if create { "FLOW.CREATE" } else { "FLOW.GET" };
    let answers = answers.clone();
    Ok(Request::Flow {
        command: Box::new(flow::parse(name, &Term::Map(options))?),
        partition: Partition::Named(b"p".to_vec()),
        done: Box::new(move |answer| {
            let found = answer.is_ok_and(|found| found != Term::Nil);
            let _sent = answers.send((n, found));
        }),
    })
}

type TestRequest = Result<Request, Box<dyn std::error::Error>>;

/// An empty shard and its log in `directory`.
fn opened(
    directory: &Path,
    limits: GroupLogLimits,
) -> Result<(ShardState, GroupLog), Box<dyn std::error::Error>> {
    let store = ColdStore::open(&directory.join("cold")).map_err(|why| format!("{why:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|why| format!("{why:?}"))?);
    let mut state = ShardState::new(60_000, (store, queue, (u64::MAX, Duration::MAX)));
    state.go_live();
    let storage = Arc::new(DirectoryStorage::open(&directory.join("log"))?);
    let (log, _) =
        GroupLog::open_replaying_records(storage, limits, |_| Ok::<_, GroupLogError>(()))?;
    Ok((state, log))
}

#[test]
fn a_round_ends_at_its_bytes_and_the_rest_follows_in_order() -> TestResult {
    let directory = std::env::temp_dir().join(format!("wf-round-bytes-{}", std::process::id()));
    let (state, log) = opened(&directory, GroupLogLimits::default())?;
    let (completions, rounds) = mpsc::channel();
    // Two creates and what completes a third.
    let links = links(log, completions, 2 * PAYLOAD + PAYLOAD / 2);
    let inbox = ShardInbox::new();
    let sender = ShardSender::new(Arc::clone(&inbox));
    let (answers, answered) = mpsc::channel();
    for n in 0..10 {
        // Each read finds what the request before it created.
        for create in [true, false] {
            assert!(sender.push(request(n, create, &answers)?, false).is_ok());
        }
    }
    let shard = std::thread::spawn(move || run(state, &inbox, &links));
    let mut taken = Vec::new();
    while taken.iter().sum::<usize>() < 20 {
        let round = rounds.recv_timeout(LIMIT)?;
        taken.push(round.finishes.len());
        for finish in round.finishes {
            finish.call(Ok(()));
        }
    }
    // The third create ends a round; its read is the first of the next.
    assert_eq!(taken, [5, 6, 6, 3]);
    let order: Vec<(usize, bool)> = answered.try_iter().collect();
    let expected: Vec<(usize, bool)> = (0..10).flat_map(|n| [(n, true); 2]).collect();
    assert_eq!(order, expected);
    drop(sender);
    assert!(shard.join().is_ok());
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn a_shard_whose_log_failed_takes_nothing_more_into_memory() -> TestResult {
    let directory = std::env::temp_dir().join(format!("wf-log-failed-{}", std::process::id()));
    // It takes no change with a payload.
    let limits = GroupLogLimits {
        max_record_bytes: PAYLOAD / 2,
        ..GroupLogLimits::default()
    };
    let (state, log) = opened(&directory, limits)?;
    let (completions, _rounds) = mpsc::channel();
    let links = links(log, completions, 1);
    let summary = Arc::clone(&links.summary);
    let inbox = ShardInbox::new();
    let sender = ShardSender::new(Arc::clone(&inbox));
    let (answers, answered) = mpsc::channel();
    let shard = std::thread::spawn(move || run(state, &inbox, &links));
    for n in 0..5 {
        assert!(sender.push(request(n, true, &answers)?, false).is_ok());
        assert_eq!(answered.recv_timeout(LIMIT)?, (n, false));
    }
    // A read would find what is not in the log.
    assert!(sender.push(request(0, false, &answers)?, false).is_ok());
    assert_eq!(answered.recv_timeout(LIMIT)?, (0, false));
    drop(sender);
    assert!(shard.join().is_ok());
    assert_eq!(summary.ready.load(Ordering::Relaxed), 1);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn a_log_without_room_takes_no_change_and_the_shard_goes_on() -> TestResult {
    let directory = std::env::temp_dir().join(format!("wf-log-room-{}", std::process::id()));
    let (state, log) = opened(&directory, GroupLogLimits::default())?;
    let (completions, rounds) = mpsc::channel();
    let links = links(log, completions, 100 * PAYLOAD);
    let summary = Arc::clone(&links.summary);
    let pressure = Arc::clone(&links.pressure);
    pressure.log().freed_by_snapshots(true);
    // Room for one create and a part of the next.
    pressure
        .log()
        .limit(0, Some(u64::try_from(PAYLOAD * 3 / 2)?));
    let inbox = ShardInbox::new();
    let sender = ShardSender::new(Arc::clone(&inbox));
    let (answers, answered) = mpsc::channel();
    for n in 0..5 {
        assert!(sender.push(request(n, true, &answers)?, false).is_ok());
    }
    // It finds what is there, whatever the log may take.
    assert!(sender.push(request(0, false, &answers)?, false).is_ok());
    let shard = std::thread::spawn(move || run(state, &inbox, &links));
    let answer = |count: usize| {
        let (mut got, until) = (Vec::new(), Instant::now() + LIMIT);
        while got.len() < count && Instant::now() < until {
            if let Ok(round) = rounds.recv_timeout(Duration::from_millis(20)) {
                let finishes = round.finishes.into_iter();
                finishes.for_each(|finish| finish.call(Ok(())));
            }
            got.extend(answered.try_iter());
        }
        got.sort_unstable();
        got
    };
    let created = [(0, true), (0, true), (1, true)];
    let refused = [(2, false), (3, false), (4, false)];
    assert_eq!(answer(6), [&created[..], &refused[..]].concat());
    assert_eq!(summary.ready.load(Ordering::Relaxed), 2);
    assert!(pressure.log().spent());
    // The next look finds that a snapshot let the log go.
    pressure.log().limit(0, None);
    assert!(sender.push(request(2, true, &answers)?, false).is_ok());
    assert_eq!(answer(1), [(2, true)]);
    drop(sender);
    assert!(shard.join().is_ok());
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

/// A claim of up to ten Flows of `flow_type` in partition `p`, packed or not;
/// it answers how many it took.
fn claim(flow_type: &str, packed: bool, taken: &mpsc::Sender<Option<usize>>) -> Request {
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
    let (taken, limit, credits) = (taken.clone(), 10, None);
    if packed {
        let done = Box::new(move |claimed: Result<PackedClaimedFlows, ServiceError>| {
            let _sent = taken.send(claimed.ok().map(|flows| flows.len()));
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
            let _sent = taken.send(claimed.ok().map(|flows| flows.len()));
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
        let until = Instant::now() + LIMIT;
        let mut took = None;
        while took.is_none() && Instant::now() < until {
            if let Ok(round) = rounds.recv_timeout(Duration::from_millis(20)) {
                let finishes = round.finishes.into_iter();
                finishes.for_each(|finish| finish.call(Ok(())));
            }
            took = claims.try_iter().next();
        }
        assert_eq!(took, Some(Some(1)));
        assert_eq!(answered.recv_timeout(LIMIT)?, (n, true));
    }
    drop(sender);
    assert!(shard.join().is_ok());
    std::fs::remove_dir_all(directory)?;
    Ok(())
}
