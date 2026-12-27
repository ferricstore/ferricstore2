//! A round ends once its changes take its share of what may wait for the log;
//! the requests it had no room for are the first of the next one (ADR-055).

use std::sync::{Arc, mpsc};
use std::time::Duration;

use wf_application::commands::flow::{self, Term};
use wf_application::commands::queue::Partition;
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

#[test]
fn a_round_ends_at_its_bytes_and_the_rest_follows_in_order() -> TestResult {
    let directory = std::env::temp_dir().join(format!("wf-round-bytes-{}", std::process::id()));
    let store = ColdStore::open(&directory.join("cold")).map_err(|why| format!("{why:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|why| format!("{why:?}"))?);
    let mut state = ShardState::new(60_000, (store, queue, (u64::MAX, Duration::MAX)));
    state.go_live();
    let storage = Arc::new(DirectoryStorage::open(&directory.join("log"))?);
    let (log, _) = GroupLog::open_replaying_records(storage, GroupLogLimits::default(), |_| {
        Ok::<_, GroupLogError>(())
    })?;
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
