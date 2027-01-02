//! Blocking claims (ADR-013) wait for a create, a due time, an expiring lease
//! or their deadline; a cancelled or stopped wait takes nothing.

use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{
    Cancellation, ClaimFlows, ClaimedFlow, CreateFlows, NewFlow, PackedClaimedFlows, QueueService,
    ServiceError,
};
use wf_node::composition::QueueNode;

use super::{TestResult, call, claim, claim_request, create, directory, flow, open};

type Claimed = Result<Vec<ClaimedFlow>, ServiceError>;

fn blocking(limit: usize, block_ms: u64) -> ClaimFlows {
    ClaimFlows {
        block_ms: Some(block_ms),
        ..claim_request(limit)
    }
}

/// Starts a claim and returns where its reply arrives.
fn start(node: &QueueNode, request: ClaimFlows) -> Receiver<(Claimed, Instant)> {
    let (sender, receiver) = mpsc::channel();
    node.claim(
        request,
        Box::new(move |result| {
            // The test may have finished and dropped the receiver.
            let _delivered = sender.send((result, Instant::now()));
        }),
    );
    receiver
}

fn ids(jobs: &[ClaimedFlow]) -> Vec<&[u8]> {
    jobs.iter().map(|job| job.id.as_slice()).collect()
}

fn wall_ms() -> TestResult<u64> {
    Ok(u64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}

const PATIENCE: Duration = Duration::from_secs(5);

/// Limits the running Flows of type `jobs`, so its claims are governed.
fn limit_running(node: &QueueNode, limit: i64) -> TestResult {
    let map = |key: &str, value: Term| Term::Map(vec![(key.as_bytes().to_vec(), value)]);
    let running = map("running", map("limit", Term::Int(limit)));
    let states = map("queued", map("governance", map("limits", running)));
    let policy = Term::Map(vec![
        (b"type".to_vec(), Term::text("jobs")),
        (b"states".to_vec(), states),
    ]);
    let command = flow::parse("FLOW.POLICY.SET", &policy)?;
    call(|reply| node.execute(command, reply))??;
    Ok(())
}

fn flow_in(id: &str, partition: &str) -> NewFlow {
    NewFlow {
        partition: Some(partition.into()),
        ..flow(id)
    }
}

fn created(flow_type: Vec<u8>, flows: Vec<NewFlow>) -> CreateFlows {
    CreateFlows {
        flow_type,
        state: b"queued".to_vec(),
        run_at_ms: None,
        priority: 0,
        flows,
    }
}

/// Parks `waiting` in order, creates a Flow in `a` and an urgent one in
/// `urgent`, and returns what every claim took.
fn taken_by(
    node: &QueueNode,
    waiting: Vec<ClaimFlows>,
    urgent: &str,
    packed: bool,
) -> TestResult<Vec<Vec<Vec<u8>>>> {
    let mut claims = Vec::new();
    for request in waiting {
        let (sender, receiver) = mpsc::channel();
        if packed {
            node.claim_due_packed(
                request,
                Box::new(move |result| {
                    let _delivered = sender.send(result.map(PackedClaimedFlows::into_unpacked));
                }),
            );
        } else {
            node.claim(
                request,
                Box::new(move |result| {
                    let _delivered = sender.send(result);
                }),
            );
        }
        claims.push(receiver);
        std::thread::sleep(Duration::from_millis(30));
    }
    // Other work first, so that both wait for the shard and it takes them in
    // one round, before a claim the first one wakes.
    let busy: Vec<NewFlow> = (0..5_000).map(|at| flow(&format!("busy-{at}"))).collect();
    let one = |id: &str, partition: &str| {
        vec![NewFlow {
            partition: Some(partition.into()),
            ..flow(id)
        }]
    };
    let creates = [
        ("other", 0, busy),
        ("jobs", 0, one("plain", "a")),
        ("jobs", 2, one("urgent", urgent)),
    ]
    .map(|(flow_type, priority, flows)| CreateFlows {
        flow_type: flow_type.into(),
        state: b"queued".to_vec(),
        run_at_ms: None,
        priority,
        flows,
    });
    for request in creates {
        node.create(request, Box::new(|_| {}));
    }
    claims
        .into_iter()
        .map(|claim| {
            let jobs = claim.recv_timeout(PATIENCE)??;
            Ok(jobs.into_iter().map(|job| job.id).collect())
        })
        .collect()
}

#[test]
fn a_blocking_claim_wakes_for_a_create() -> TestResult {
    let directory = directory("block-create")?;
    let node = open(&directory, 4)?;
    let started = Instant::now();
    let waiting = start(&node, blocking(1, 10_000));
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        waiting.try_recv().is_err(),
        "returned before any Flow existed"
    );
    assert!(create(&node, &["late"])?.iter().all(Result::is_ok));
    let (result, at) = waiting.recv_timeout(PATIENCE)?;
    assert_eq!(ids(&result?), vec![b"late".as_slice()]);
    assert!(at.duration_since(started) < Duration::from_secs(3));
    drop(node);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

/// What a narrow claim may take: only a partition, or only a priority.
type Narrow = (Option<&'static str>, Option<u8>);

/// The plain Flow wakes the first claim, which takes the urgent one; the
/// urgent one wakes the narrow claim, which finds it gone. The third claim
/// can take the plain Flow and has to hear of it. (Governed claims spend a
/// credit first, so the narrow one may still get there before the first.)
fn passes_its_wake_on(
    (urgent, (partition, priority)): (&str, Narrow),
    packed: bool,
    governed: bool,
) -> TestResult {
    let case = format!("urgent in {urgent}, packed {packed}, governed {governed}");
    let directory = directory("block-pass-on")?;
    let node = open(&directory, 1)?;
    if governed {
        limit_running(&node, 10)?;
    }
    let any = || ClaimFlows {
        any_partition: true,
        ..blocking(1, 2_000)
    };
    let narrow = ClaimFlows {
        partitions: partition.map(|name| vec![name.into()]),
        any_partition: partition.is_none(),
        priority,
        ..any()
    };
    let mut taken = taken_by(&node, vec![any(), narrow, any()], urgent, packed)?.concat();
    taken.sort();
    assert_eq!(taken, [b"plain".to_vec(), b"urgent".to_vec()], "{case}");
    drop(node);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn a_claim_that_takes_another_flow_than_it_woke_for_wakes_the_next() -> TestResult {
    let narrow: [(&str, Narrow); 2] = [("b", (Some("b"), None)), ("a", (None, Some(2)))];
    let kinds = [(false, false), (false, true), (true, false), (true, true)];
    let cases = narrow
        .into_iter()
        .flat_map(|case| kinds.map(|(packed, governed)| (case, packed, governed)));
    let running: Vec<_> = cases
        .map(|(case, packed, governed)| {
            std::thread::spawn(move || {
                passes_its_wake_on(case, packed, governed).map_err(|error| error.to_string())
            })
        })
        .collect();
    for case in running {
        case.join().map_err(|_| "a case failed")??;
    }
    Ok(())
}

#[test]
fn a_blocking_claim_wakes_for_a_release() -> TestResult {
    let directory = directory("block-release")?;
    let node = open(&directory, 4)?;
    assert!(create(&node, &["back"])?.iter().all(Result::is_ok));
    let held = claim(&node, 1)?;
    let held = held.first().ok_or("nothing is due")?;
    let waiting = start(&node, blocking(1, 10_000));
    std::thread::sleep(Duration::from_millis(200));
    assert!(waiting.try_recv().is_err(), "took a leased Flow");
    let options = [
        ("id", Term::Bin(held.id.clone())),
        ("partition_key", Term::Bin(held.partition.clone())),
        ("lease_token", Term::Bin(held.lease_token.clone())),
        ("fencing_token", Term::int(held.fence)),
    ];
    let options = options.map(|(key, value)| (key.as_bytes().to_vec(), value));
    let release = flow::parse("FLOW.RELEASE", &Term::Map(options.into()))?;
    let released = Instant::now();
    call(|reply| node.execute(release, reply))??;
    let (result, at) = waiting.recv_timeout(PATIENCE)?;
    let jobs = result?;
    assert_eq!(ids(&jobs), vec![b"back".as_slice()]);
    assert_eq!(jobs.first().map(|job| job.fence), Some(held.fence + 2));
    assert!(at.duration_since(released) < Duration::from_secs(3));
    drop(node);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn a_blocking_claim_returns_nothing_at_its_deadline() -> TestResult {
    let directory = directory("block-deadline")?;
    let node = open(&directory, 4)?;
    let started = Instant::now();
    let (result, at) = start(&node, blocking(3, 250)).recv_timeout(PATIENCE)?;
    assert_eq!(result?, Vec::new());
    let waited = at.duration_since(started);
    assert!(waited >= Duration::from_millis(240), "{waited:?}");
    assert!(waited < Duration::from_secs(2), "{waited:?}");
    drop(node);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

/// The Flow falls due 400 ms after `scheduled`; the claim must not take it
/// sooner. Measured from before the create: a synced create can take a
/// few hundred milliseconds on a loaded machine, and the claim then
/// rightly waits less once it starts.
#[test]
fn a_blocking_claim_wakes_when_a_scheduled_flow_falls_due() -> TestResult {
    let directory = directory("block-due")?;
    let node = open(&directory, 4)?;
    let scheduled = Instant::now();
    let request = CreateFlows {
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        run_at_ms: Some(wall_ms()? + 400),
        priority: 0,
        flows: vec![flow("soon")],
    };
    assert_eq!(call(|reply| node.create(request, reply))??, vec![Ok(())]);
    let started = Instant::now();
    let (result, at) = start(&node, blocking(1, 10_000)).recv_timeout(PATIENCE)?;
    assert_eq!(ids(&result?), vec![b"soon".as_slice()]);
    let since_scheduled = at.duration_since(scheduled);
    assert!(
        since_scheduled >= Duration::from_millis(390),
        "{since_scheduled:?}"
    );
    let waited = at.duration_since(started);
    assert!(waited < Duration::from_secs(3), "{waited:?}");
    drop(node);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

/// A claim asks one shard for its Flow first, and the others when that has
/// none now; it hears from each when its next one falls due.
#[test]
fn a_waiting_claim_knows_when_each_shard_has_a_flow_due() -> TestResult {
    let directory = directory("block-due-shards")?;
    let node = open(&directory, 4)?;
    let schedule = |id: String, partition: String, at: u64| -> TestResult {
        let request = CreateFlows {
            flow_type: b"jobs".to_vec(),
            state: b"queued".to_vec(),
            run_at_ms: Some(at),
            priority: 0,
            flows: vec![NewFlow {
                partition: Some(partition.into_bytes()),
                ..flow(&id)
            }],
        };
        assert_eq!(call(|reply| node.create(request, reply))??, [Ok(())]);
        Ok(())
    };
    for at in 0..8 {
        schedule(
            format!("later-{at}"),
            format!("p{at}"),
            wall_ms()? + 3_600_000,
        )?;
    }
    let waiting = || ClaimFlows {
        any_partition: true,
        ..blocking(1, 1_500)
    };
    let mut taken = Vec::new();
    for at in 0..8 {
        schedule(format!("soon-{at}"), format!("p{at}"), wall_ms()? + 50)?;
        let jobs = if at % 2 == 0 {
            start(&node, waiting()).recv_timeout(PATIENCE)?.0?
        } else {
            call(|reply| node.claim_due_packed(waiting(), reply))??.into_unpacked()
        };
        taken.extend(
            jobs.into_iter()
                .map(|job| String::from_utf8_lossy(&job.id).into_owned()),
        );
    }
    let soon: Vec<String> = (0..8).map(|at| format!("soon-{at}")).collect();
    assert_eq!(taken, soon);
    drop(node);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn a_blocking_reclaim_wakes_when_a_lease_expires() -> TestResult {
    let directory = directory("block-lease")?;
    let node = open(&directory, 4)?;
    assert!(create(&node, &["held"])?.iter().all(Result::is_ok));
    let short = ClaimFlows {
        lease_ms: 300,
        ..claim_request(1)
    };
    let first = call(|reply| node.claim(short, reply))??;
    let fence = first.first().ok_or("no claim")?.fence;
    let reclaim = ClaimFlows {
        reclaim: Some(25),
        ..blocking(1, 10_000)
    };
    let (result, _) = start(&node, reclaim).recv_timeout(PATIENCE)?;
    let jobs = result?;
    assert_eq!(ids(&jobs), vec![b"held".as_slice()]);
    assert_eq!(jobs.first().map(|job| job.fence), Some(fence + 1));
    drop(node);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

/// Two workers wait; the first takes a job that comes and is lost with it. The
/// other began to wait before the job was there, and takes it over when its
/// lease ends.
fn takes_over(packed: bool, governed: bool) -> TestResult {
    let case = format!("packed {packed}, governed {governed}");
    let directory = directory("block-lost")?;
    let node = open(&directory, 4)?;
    if governed {
        limit_running(&node, 10)?;
    }
    let (sender, answers) = mpsc::channel();
    for _ in 0..2 {
        let (reclaim, lease_ms) = (Some(0), 300);
        let request = ClaimFlows {
            reclaim,
            lease_ms,
            ..blocking(1, 10_000)
        };
        let answers = sender.clone();
        let reply = move |result| {
            let _delivered = answers.send((result, Instant::now()));
        };
        if packed {
            let reply = move |result: Result<PackedClaimedFlows, _>| {
                reply(result.map(PackedClaimedFlows::into_unpacked));
            };
            node.claim_due_packed(request, Box::new(reply));
        } else {
            node.claim(request, Box::new(reply));
        }
    }
    std::thread::sleep(Duration::from_millis(100));
    // The first lease begins after this, however late its answer is read.
    let made = Instant::now();
    assert!(create(&node, &["job"])?.iter().all(Result::is_ok));
    let (first, _): (Claimed, Instant) = answers.recv_timeout(PATIENCE)?;
    let (second, over) = answers.recv_timeout(PATIENCE).map_err(|_| case.clone())?;
    let fences: Vec<(Vec<u8>, u64)> = [first?, second?]
        .concat()
        .into_iter()
        .map(|job| (job.id, job.fence))
        .collect();
    assert_eq!(
        fences,
        [(b"job".to_vec(), 1), (b"job".to_vec(), 2)],
        "{case}"
    );
    let waited = over.duration_since(made);
    assert!(waited > Duration::from_millis(298), "{case}: {waited:?}");
    drop(node);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn a_waiting_claim_takes_over_a_job_lost_after_it_began_to_wait() -> TestResult {
    for (packed, governed) in [(false, false), (true, false), (false, true), (true, true)] {
        takes_over(packed, governed)?;
    }
    Ok(())
}

/// The answer of `claim`, while the shard of partition `busy` has other work
/// and so looks for lost jobs sooner than those that idle.
fn answer_beside(
    node: &QueueNode,
    claim: &Receiver<(Claimed, Instant)>,
    busy: &str,
) -> TestResult<Vec<ClaimedFlow>> {
    let until = Instant::now() + PATIENCE;
    loop {
        match claim.recv_timeout(Duration::from_millis(1)) {
            Ok((jobs, _)) => return Ok(jobs?),
            Err(_) if Instant::now() > until => return Err("a claim waits beside a job".into()),
            Err(_) => {}
        }
        let (flow_type, flows) = (b"other".to_vec(), vec![flow_in("other", busy)]);
        call(|reply| node.create(created(flow_type, flows), reply))??;
    }
}

/// A worker is lost with a job on each shard, and as many wait to take over.
/// Each shard tells of its job when it next looks. By then whoever another
/// shard woke may have taken it, and has to leave its own to the next.
#[test]
fn as_many_waiting_claims_take_over_the_jobs_of_a_lost_worker() -> TestResult {
    let directory = directory("block-lost-many")?;
    let node = open(&directory, 4)?;
    let partitions = ["0", "1", "2", "3"].map(|bucket| format!("__flow_auto__:{bucket}"));
    for round in 0..10 {
        let takeover = || ClaimFlows {
            states: vec![b"running".to_vec()],
            ..blocking(1, 20_000)
        };
        let waiting = partitions.each_ref().map(|_| start(&node, takeover()));
        std::thread::sleep(Duration::from_millis(5));
        let job = format!("job-{round}");
        let jobs = partitions.iter().map(|partition| flow_in(&job, partition));
        let jobs = created(b"jobs".to_vec(), jobs.collect());
        call(|reply| node.create(jobs, reply))??;
        let lost = ClaimFlows {
            lease_ms: 5,
            ..claim_request(partitions.len())
        };
        let lost = call(|reply| node.claim(lost, reply))??;
        assert_eq!(lost.len(), partitions.len());
        let mut over = Vec::new();
        for claim in &waiting {
            let jobs = answer_beside(&node, claim, "__flow_auto__:0")
                .map_err(|error| format!("round {round}, after {over:?}: {error}"))?;
            over.extend(jobs.into_iter().map(|job| job.partition));
        }
        over.sort_unstable();
        let all: Vec<&[u8]> = partitions.iter().map(String::as_bytes).collect();
        assert_eq!(over, all);
    }
    drop(node);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn block_zero_waits_until_a_flow_arrives() -> TestResult {
    let directory = directory("block-forever")?;
    let node = open(&directory, 2)?;
    let waiting = start(&node, blocking(1, 0));
    std::thread::sleep(Duration::from_millis(500));
    assert!(waiting.try_recv().is_err(), "a forever claim returned");
    assert!(create(&node, &["x"])?.iter().all(Result::is_ok));
    let (result, _) = waiting.recv_timeout(PATIENCE)?;
    assert_eq!(ids(&result?), vec![b"x".as_slice()]);
    drop(node);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn a_cancelled_blocking_claim_takes_nothing() -> TestResult {
    let directory = directory("block-cancel")?;
    let node = open(&directory, 2)?;
    let cancellation = Cancellation::new();
    let request = ClaimFlows {
        cancellation: Some(cancellation.clone()),
        ..blocking(1, 0)
    };
    let waiting = start(&node, request);
    std::thread::sleep(Duration::from_millis(100));
    cancellation.cancel();
    let (result, _) = waiting.recv_timeout(PATIENCE)?;
    assert_eq!(result?, Vec::new());
    assert!(create(&node, &["kept"])?.iter().all(Result::is_ok));
    assert_eq!(ids(&claim(&node, 5)?), vec![b"kept".as_slice()]);
    drop(node);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn stopping_the_node_fails_a_parked_claim() -> TestResult {
    let directory = directory("block-stop")?;
    let node = open(&directory, 2)?;
    let waiting = start(&node, blocking(1, 0));
    std::thread::sleep(Duration::from_millis(100));
    drop(node);
    let (result, _) = waiting.recv_timeout(PATIENCE)?;
    assert_eq!(result, Err(ServiceError::Unavailable));
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn the_node_parks_at_most_its_waiter_limit() -> TestResult {
    // Elixir: "blocking workers share a server-wide waiter budget"
    // (rest-of-suite audit): past 65,536 parked claims the next is refused
    // at once and the parked ones keep waiting.
    let node = open(&directory("blocking-waiter-limit")?, 4)?;
    let (sender, receiver) = mpsc::channel();
    for _ in 0..=65_536 {
        let sender = sender.clone();
        node.claim(
            blocking(1, 60_000),
            Box::new(move |result| {
                let _delivered = sender.send(result);
            }),
        );
    }
    let first = receiver.recv_timeout(Duration::from_secs(60))?;
    assert!(
        matches!(first, Err(ServiceError::TooManyWaiting)),
        "{first:?}"
    );
    assert!(receiver.recv_timeout(Duration::from_millis(300)).is_err());
    Ok(())
}
