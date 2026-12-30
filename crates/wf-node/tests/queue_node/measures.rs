//! What a node tells of itself (ADR-051): each event its Flows' histories
//! hold is counted once by the node that decided it, and by no other or
//! later one; how long Flows wait, what is refused, and how a log that
//! failed leaves the node not ready.

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{ClaimFlows, QueueService};
use wf_node::composition::{Admission, Measures, QueueNode, QueueNodeConfig, ShardMeasures};
use wf_storage::log::{DirectoryStorage, SegmentStorage, SegmentWriter};

use super::{
    TestResult, call, claim, claim_request, complete, completion, create, directory, open,
    open_with,
};

/// Options as `name=value` words: a number where the option takes one.
fn options(words: &str) -> Term {
    let entries = words.split_whitespace().filter_map(|word| {
        let (name, value) = word.split_once('=')?;
        let number = name.ends_with("_ms") || name == "fencing_token";
        let value = match value.parse() {
            Ok(value) if number => Term::Int(value),
            _ => Term::text(value),
        };
        Some((name.as_bytes().to_vec(), value))
    });
    Term::Map(entries.collect())
}

/// Runs a command whose options are `words` and then `more`.
fn attempt(
    node: &QueueNode,
    name: &str,
    words: &str,
    more: Vec<(&str, Term)>,
) -> TestResult<Result<Term, String>> {
    let Term::Map(mut entries) = options(words) else {
        return Err("no options".into());
    };
    entries.extend(
        more.into_iter()
            .map(|(name, value)| (name.as_bytes().to_vec(), value)),
    );
    let command = flow::parse(name, &Term::Map(entries))?;
    let answer = call(|reply| node.execute(command, reply))?;
    Ok(answer.map_err(|error| format!("{name} {words}: {error:?}")))
}

fn run(node: &QueueNode, name: &str, words: &str) -> TestResult<Term> {
    Ok(attempt(node, name, words, Vec::new())??)
}

fn field(record: &Term, name: &str) -> Term {
    record.get(name.as_bytes()).cloned().unwrap_or(Term::Nil)
}

/// The guard of the lease Flow `id` of partition `p` has now, as words.
fn leased(node: &QueueNode, id: &str) -> TestResult<String> {
    let record = run(node, "FLOW.GET", &format!("id={id} partition_key=p"))?;
    let (Term::Bin(token), Term::Int(fence)) = (
        field(&record, "lease_token"),
        field(&record, "fencing_token"),
    ) else {
        return Err(format!("{id} has no lease: {record:?}").into());
    };
    let token = String::from_utf8(token)?;
    Ok(format!(
        "id={id} partition_key=p lease_token={token} fencing_token={fence}"
    ))
}

/// Claims `limit` Flows of `flow_type` in partition `p` for `lease_ms`.
fn take(node: &QueueNode, flow_type: &str, (limit, lease_ms): (usize, u64)) -> TestResult<usize> {
    let request = ClaimFlows {
        flow_type: flow_type.into(),
        states: Vec::new(),
        partitions: Some(vec![b"p".to_vec()]),
        lease_ms,
        reclaim: Some(50),
        ..claim_request(limit)
    };
    Ok(call(|reply| node.claim(request, reply))??.len())
}

/// A Flow that waits for its three children hears from each of them.
fn parent(node: &QueueNode) -> TestResult {
    run(
        node,
        "FLOW.CREATE",
        "id=par type=parents state=queued partition_key=p",
    )?;
    assert_eq!(take(node, "parents", (1, 60_000))?, 1);
    let child = |id: &str| options(&format!("id={id} type=children"));
    attempt(
        node,
        "FLOW.SPAWN_CHILDREN",
        &format!(
            "{} group_id=g wait=all wait_state=waiting success=done failure=broken",
            leased(node, "par")?
        ),
        vec![(
            "children",
            Term::List(vec![child("k0"), child("k1"), child("k2")]),
        )],
    )??;
    assert_eq!(take(node, "children", (3, 60_000))?, 3);
    run(node, "FLOW.COMPLETE", &leased(node, "k0")?)?;
    run(node, "FLOW.COMPLETE", &leased(node, "k1")?)?;
    run(node, "FLOW.COMPLETE", &leased(node, "k2")?)?;
    Ok(())
}

/// Changes Flows in every way there is, some of them refused: their ids, all
/// in partition `p`.
fn everything(node: &QueueNode) -> TestResult<Vec<String>> {
    for id in ["a", "b", "c", "d", "e"] {
        run(
            node,
            "FLOW.CREATE",
            &format!("id={id} type=jobs state=queued partition_key=p"),
        )?;
    }
    assert_eq!(take(node, "jobs", (5, 60_000))?, 5);
    run(
        node,
        "FLOW.EXTEND_LEASE",
        &format!("{} lease_ms=90000", leased(node, "a")?),
    )?;
    let step = "from_state=queued to_state=next lease_ms=60000";
    run(
        node,
        "FLOW.STEP_CONTINUE",
        &format!("{} {step}", leased(node, "a")?),
    )?;
    run(node, "FLOW.COMPLETE", &leased(node, "a")?)?;
    run(
        node,
        "FLOW.RETRY",
        &format!("{} error=late", leased(node, "b")?),
    )?;
    run(node, "FLOW.FAIL", &leased(node, "c")?)?;
    // A batch that is refused whole did nothing, though it began to.
    let item = |words: &str| {
        let guard = options(words);
        Term::List(vec![
            field(&guard, "id"),
            field(&guard, "lease_token"),
            field(&guard, "fencing_token"),
        ])
    };
    let stale = "id=e lease_token=none fencing_token=99";
    let items = Term::List(vec![item(&leased(node, "d")?), item(stale)]);
    let refused = attempt(
        node,
        "FLOW.RETRY_MANY",
        "partition_key=p",
        vec![("items", items), ("independent", Term::Bool(false))],
    );
    assert!(refused?.is_err());
    run(node, "FLOW.RELEASE", &leased(node, "d")?)?;
    run(node, "FLOW.CANCEL", &leased(node, "e")?)?;

    let plain = "state=queued partition_key=p";
    run(node, "FLOW.CREATE", &format!("id=f type=moves {plain}"))?;
    let step = "id=f partition_key=p fencing_token=0";
    run(
        node,
        "FLOW.TRANSITION",
        &format!("{step} from_state=queued to_state=other"),
    )?;
    let long = "x".repeat(200);
    run(
        node,
        "FLOW.TRANSITION",
        &format!("{step} from_state=other to_state=more payload={long}"),
    )?;
    run(
        node,
        "FLOW.SIGNAL",
        "id=f partition_key=p signal=go if_state=more transition_to=signaled",
    )?;
    run(
        node,
        "FLOW.VALUE.PUT",
        "value=v name=n owner_flow_id=f partition_key=p",
    )?;

    // A lease that ended is taken over.
    run(node, "FLOW.CREATE", &format!("id=r type=lost {plain}"))?;
    assert_eq!(take(node, "lost", (1, 1))?, 1);
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(take(node, "lost", (1, 60_000))?, 1);

    run(
        node,
        "FLOW.START_AND_CLAIM",
        "id=s type=direct initial_state=one worker=w partition_key=p",
    )?;

    parent(node)?;
    let ids = [
        "a", "b", "c", "d", "e", "f", "r", "s", "par", "k0", "k1", "k2",
    ];
    Ok(ids.map(str::to_owned).to_vec())
}

/// How many events of each name the histories of `ids` hold.
fn histories(node: &QueueNode, ids: &[String]) -> TestResult<BTreeMap<String, u64>> {
    let mut held = BTreeMap::new();
    for id in ids {
        let Term::List(events) = run(node, "FLOW.HISTORY", &format!("id={id} partition_key=p"))?
        else {
            return Err("history is not a list".into());
        };
        for event in events {
            let Term::List(parts) = event else {
                return Err("an event is not a list".into());
            };
            let Term::Bin(name) = field(parts.get(1).ok_or("no fields")?, "event") else {
                return Err("an event has no name".into());
            };
            *held.entry(String::from_utf8(name)?).or_default() += 1;
        }
    }
    Ok(held)
}

/// What the node counted, without what it counted nothing of.
fn counted(node: &QueueNode) -> BTreeMap<String, u64> {
    let events = node.measure().events.into_iter();
    events
        .filter(|(_, count)| *count > 0)
        .map(|(name, count)| (name.to_owned(), count))
        .collect()
}

#[test]
fn a_node_counts_what_its_flows_histories_say_and_a_restart_counts_anew() -> TestResult {
    let path = directory("measures")?;
    let node = open(&path, 4)?;
    let ids = everything(&node)?;
    let held = histories(&node, &ids)?;
    for name in [
        "created",
        "claimed",
        "transitioned",
        "step_continued",
        "completed",
        "failed",
        "retry",
        "lease_extended",
        "cancelled",
        "child_completed",
        "children_spawned",
        "value_put",
        "signaled",
        "released",
    ] {
        assert!(held.contains_key(name), "the test does no {name}: {held:?}");
    }
    let mut counts = counted(&node);
    // A history says of both that the Flow was claimed.
    assert_eq!(counts.remove("reclaimed"), Some(1));
    *counts.entry("claimed".to_owned()).or_default() += 1;
    assert_eq!(counts, held);
    drop(node);

    // The next node reads the log and decides nothing itself.
    let node = open(&path, 2)?;
    assert_eq!(histories(&node, &ids)?, held);
    assert_eq!(counted(&node), BTreeMap::new());
    Ok(())
}

#[test]
fn a_node_counts_its_fast_commands_and_the_flows_retention_removes() -> TestResult {
    let path = directory("measures-fast")?;
    let config = QueueNodeConfig {
        shards: 4,
        retention_ms: 50,
        ..QueueNodeConfig::default()
    };
    let node = open_with(&path, config)?;
    let ids = ["a", "b", "c", "d", "e", "f", "g"];
    assert!(create(&node, &ids)?.iter().all(Result::is_ok));
    // One that is there already is refused, and is no event.
    assert!(create(&node, &["a"])?.iter().all(Result::is_err));
    let jobs = claim(&node, 5)?;
    let done = complete(&node, jobs.iter().take(3).map(completion).collect())?;
    assert!(done.iter().all(Result::is_ok));
    let until = Instant::now() + Duration::from_secs(20);
    let expected = [
        ("claimed".to_owned(), 5),
        ("completed".to_owned(), 3),
        ("created".to_owned(), 7),
        ("expired".to_owned(), 3),
    ];
    let expected = BTreeMap::from(expected);
    while counted(&node) != expected {
        assert!(Instant::now() < until, "{:?}", counted(&node));
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

/// The shards' measures added up; the longest wait is their longest.
fn together(measures: &Measures) -> TestResult<ShardMeasures> {
    let mut sum = ShardMeasures {
        oldest_due_ms: Some(0),
        ..ShardMeasures::default()
    };
    for shard in &measures.shards {
        sum.waiting += shard.waiting;
        sum.leased += shard.leased;
        sum.backlog += shard.backlog;
        let waited = shard.oldest_due_ms.ok_or("a shard did not answer")?;
        sum.oldest_due_ms = sum.oldest_due_ms.max(Some(waited));
    }
    Ok(sum)
}

#[test]
fn a_node_tells_how_many_flows_wait_and_how_long() -> TestResult {
    let path = directory("measures-waiting")?;
    let node = open(&path, 4)?;
    let nothing = together(&node.measure())?;
    assert_eq!(nothing.oldest_due_ms, Some(0));
    assert_eq!((nothing.waiting, nothing.leased), (0, 0));
    // One is due only tomorrow: it waits, and has not waited yet.
    run(
        &node,
        "FLOW.CREATE",
        "id=later type=jobs state=queued run_at_ms=4102444800000",
    )?;
    assert_eq!(together(&node.measure())?.oldest_due_ms, Some(0));
    create(&node, &["a", "b"])?;
    let made = Instant::now();
    std::thread::sleep(Duration::from_millis(60));
    let measures = together(&node.measure())?;
    let most = u64::try_from(made.elapsed().as_millis())? + 1_000;
    let waited = measures.oldest_due_ms.ok_or("no answer")?;
    assert!((50..most).contains(&waited), "{waited} ms");
    assert_eq!((measures.waiting, measures.leased), (3, 0));
    // A lease is no wait, however old its Flow.
    assert_eq!(claim(&node, 5)?.len(), 2);
    let measures = together(&node.measure())?;
    assert_eq!((measures.waiting, measures.leased), (1, 2));
    assert_eq!(measures.oldest_due_ms, Some(0));
    assert_eq!(measures.backlog, 0);
    Ok(())
}

#[test]
fn a_node_counts_what_it_refuses_as_busy() -> TestResult {
    let path = directory("measures-busy")?;
    let admission = Admission {
        new_work: 0,
        ..Admission::default()
    };
    let config = QueueNodeConfig {
        admission,
        ..QueueNodeConfig::default()
    };
    let node = open_with(&path, config)?;
    for id in ["a", "b"] {
        assert!(create(&node, &[id]).is_err());
    }
    let measures = node.measure();
    assert_eq!((measures.busy_new, measures.busy_other), (2, 0));
    Ok(())
}

/// A log whose writes fail once told to.
struct Failing {
    inner: DirectoryStorage,
    fails: Arc<AtomicBool>,
}

struct FailingWriter {
    inner: Box<dyn SegmentWriter>,
    fails: Arc<AtomicBool>,
}

impl Failing {
    fn writer(&self, inner: Box<dyn SegmentWriter>) -> Box<dyn SegmentWriter> {
        Box::new(FailingWriter {
            inner,
            fails: Arc::clone(&self.fails),
        })
    }
}

impl SegmentStorage for Failing {
    fn segments(&self) -> io::Result<Vec<u64>> {
        self.inner.segments()
    }
    fn read(&self, segment: u64) -> io::Result<Vec<u8>> {
        self.inner.read(segment)
    }
    fn create(&self, segment: u64) -> io::Result<Box<dyn SegmentWriter>> {
        Ok(self.writer(self.inner.create(segment)?))
    }
    fn reopen(&self, segment: u64) -> io::Result<Box<dyn SegmentWriter>> {
        Ok(self.writer(self.inner.reopen(segment)?))
    }
    fn truncate(&self, segment: u64, length: u64) -> io::Result<()> {
        self.inner.truncate(segment, length)
    }
    fn remove(&self, segment: u64) -> io::Result<()> {
        self.inner.remove(segment)
    }
    fn exclusive(&self) -> io::Result<Box<dyn Send>> {
        self.inner.exclusive()
    }
}

impl SegmentWriter for FailingWriter {
    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.inner.append(bytes)
    }
    fn sync(&mut self) -> io::Result<()> {
        if self.fails.load(Ordering::SeqCst) {
            return Err(io::Error::other("no space left"));
        }
        self.inner.sync()
    }
    fn seal(&mut self) -> io::Result<()> {
        self.inner.seal()
    }
}

/// A node on its own whose log failed refuses every command until it is
/// restarted: a balancer that asks must be told.
#[test]
fn a_node_whose_log_failed_is_not_ready_and_says_so() -> TestResult {
    let path = directory("measures-failed")?;
    let fails = Arc::new(AtomicBool::new(false));
    let log = Failing {
        inner: DirectoryStorage::open(&path.join("log"))?,
        fails: Arc::clone(&fails),
    };
    let node = QueueNode::open_with_log(&path, QueueNodeConfig::default(), Arc::new(log))?;
    create(&node, &["a"])?;
    assert!(node.ready() && !node.measure().log.failed);
    fails.store(true, Ordering::SeqCst);
    assert!(create(&node, &["b"]).is_err());
    assert!(create(&node, &["c"]).is_err(), "it takes work again");
    assert!(node.measure().log.failed);
    assert!(!node.ready(), "ready, and it refuses everything");
    Ok(())
}

/// A node whose log failed holds changes its log does not: it does not say
/// that there is nothing to take either (ADR-065).
#[test]
fn a_node_whose_log_failed_does_not_say_that_there_is_nothing() -> TestResult {
    let path = directory("claims-failed")?;
    let fails = Arc::new(AtomicBool::new(false));
    let log = Failing {
        inner: DirectoryStorage::open(&path.join("log"))?,
        fails: Arc::clone(&fails),
    };
    let node = QueueNode::open_with_log(&path, QueueNodeConfig::default(), Arc::new(log))?;
    let nothing = ClaimFlows {
        flow_type: b"other".to_vec(),
        partitions: Some(vec![b"p".to_vec()]),
        ..claim_request(1)
    };
    let packed = |request| call(|reply| node.claim_due_packed(request, reply));
    let claimed = call(|reply| node.claim(nothing.clone(), reply))??;
    assert_eq!((claimed.len(), packed(nothing.clone())??.len()), (0, 0));
    fails.store(true, Ordering::SeqCst);
    assert!(create(&node, &["b"]).is_err());
    let claimed = call(|reply| node.claim(nothing.clone(), reply))?;
    assert!(claimed.is_err(), "it says that it took {claimed:?}");
    let claimed = packed(nothing)?;
    assert!(claimed.is_err(), "it says that it took {claimed:?}");
    Ok(())
}
