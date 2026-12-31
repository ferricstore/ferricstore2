//! Values above 64 KiB on disk (ADR-029): a payload, result or error larger
//! than any read returns inline moves to the cold files at the end of its
//! round, and every read still finds it, across a snapshot, a crash and the
//! Flow's finish; a snapshot names it without carrying its bytes.

use std::path::Path;
use std::time::{Duration, Instant};

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{
    ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, NewFlow, QueueService,
};
use wf_node::composition::{QueueNode, QueueNodeConfig};

use super::kept_on_disk::{cold_bytes, cold_files, new_cold_bytes, snapshot_bytes, wait_for_cold};
use super::{TestResult, call, claim_request, directory, open_with};

/// Above the largest value a read returns inline (64 KiB).
const BIG: usize = 100_000;

/// Big values go to disk at the end of their round.
fn config() -> QueueNodeConfig {
    QueueNodeConfig {
        shards: 2,
        snapshot_segments: 0,
        value_disk_after: Duration::ZERO,
        ..QueueNodeConfig::default()
    }
}

/// `length` bytes no other value repeats, to find in a file.
fn value(tag: &str, length: usize) -> Vec<u8> {
    let mut bytes = format!("{tag}:")
        .into_bytes()
        .repeat(length / (tag.len() + 1) + 1);
    bytes.truncate(length);
    bytes
}

fn create(node: &QueueNode, id: &str, payload: Vec<u8>) -> TestResult {
    let request = CreateFlows {
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        run_at_ms: None,
        priority: 0,
        flows: vec![NewFlow {
            id: id.as_bytes().to_vec(),
            partition: Some(b"p".to_vec()),
            payload: Some(payload),
        }],
    };
    for outcome in call(|reply| node.create(request, reply))?? {
        outcome?;
    }
    Ok(())
}

fn claim_one(node: &QueueNode) -> TestResult<ClaimedFlow> {
    let request = ClaimFlows {
        partitions: Some(vec![b"p".to_vec()]),
        ..claim_request(1)
    };
    let mut claimed = call(|reply| node.claim(request, reply))??;
    claimed.pop().ok_or_else(|| "nothing to claim".into())
}

fn complete(node: &QueueNode, job: &ClaimedFlow, result: Vec<u8>) -> TestResult {
    let completion = CompleteFlow {
        id: job.id.clone(),
        partition: Some(job.partition.clone()),
        lease_token: job.lease_token.clone(),
        fence: job.fence,
        result: Some(result),
    };
    for outcome in call(|reply| node.complete(vec![completion], reply))?? {
        outcome?;
    }
    Ok(())
}

fn run(node: &QueueNode, name: &str, entries: &[(&str, Term)]) -> TestResult<Term> {
    let args = Term::Map(
        entries
            .iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
            .collect(),
    );
    let command = flow::parse(name, &args)?;
    Ok(call(|reply| node.execute(command, reply))??)
}

fn field(term: &Term, key: &str) -> Term {
    term.get(key.as_bytes()).cloned().unwrap_or(Term::Nil)
}

fn get(node: &QueueNode, id: &str) -> TestResult<Term> {
    run(
        node,
        "FLOW.GET",
        &[
            ("id", Term::text(id)),
            ("partition_key", Term::text("p")),
            ("full", Term::Bool(true)),
        ],
    )
}

/// The Flow's payload, and its result when it has one, read by reference:
/// a read never returns them inline, only their size.
fn read_values(node: &QueueNode, id: &str) -> TestResult<Vec<Term>> {
    let flow = get(node, id)?;
    let mut refs = vec![field(&flow, "payload_ref")];
    assert_eq!(field(&flow, "payload_omitted"), Term::Bool(true), "{id}");
    assert_eq!(field(&flow, "payload_size"), Term::Int(i64::try_from(BIG)?));
    if field(&flow, "result_ref") != Term::Nil {
        refs.push(field(&flow, "result_ref"));
        assert_eq!(field(&flow, "result_omitted"), Term::Bool(true), "{id}");
    }
    let max_bytes = ("max_bytes", Term::Int(i64::try_from(2 * BIG)?));
    match run(
        node,
        "FLOW.VALUE.MGET",
        &[("refs", Term::List(refs)), max_bytes],
    )? {
        Term::List(values) => Ok(values),
        other => Err(format!("refs read as {other:?}").into()),
    }
}

fn assert_absent(snapshot: &[u8], value: &[u8], what: &str) {
    assert!(
        !snapshot.windows(value.len()).any(|window| window == value),
        "the snapshot carries {what}"
    );
}

#[test]
fn a_big_payload_goes_to_disk_at_the_end_of_its_round_and_still_reads() -> TestResult {
    let path = directory("big-values")?;
    let node = open_with(&path, config())?;
    let payload = value("payload-a", BIG);
    create(&node, "a", payload.clone())?;
    wait_for_cold(&path, u64::try_from(BIG)?)?;
    assert_eq!(read_values(&node, "a")?, vec![Term::Bin(payload.clone())]);
    // Claimed and completed with a big result, the Flow finishes and
    // still reads both.
    let job = claim_one(&node)?;
    let result = value("result-a", BIG);
    complete(&node, &job, result.clone())?;
    std::thread::sleep(Duration::from_millis(600));
    assert_eq!(
        read_values(&node, "a")?,
        vec![Term::Bin(payload), Term::Bin(result)]
    );
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[test]
fn a_snapshot_names_big_payloads_without_their_bytes() -> TestResult {
    let path = directory("big-values-snapshot")?;
    let node = open_with(&path, config())?;
    let payloads: Vec<Vec<u8>> = (0..3)
        .map(|index| value(&format!("snap-{index}"), BIG))
        .collect();
    for (index, payload) in payloads.iter().enumerate() {
        create(&node, &format!("s{index}"), payload.clone())?;
    }
    wait_for_cold(&path, u64::try_from(3 * BIG)?)?;
    node.snapshot()?;
    let snapshot = snapshot_bytes(&path)?;
    assert!(snapshot.len() < BIG, "snapshot of {} bytes", snapshot.len());
    for (index, payload) in payloads.iter().enumerate() {
        assert_absent(&snapshot, payload, &format!("payload {index}"));
    }
    drop(node);
    // Restored from the snapshot, each still reads.
    let node = open_with(&path, config())?;
    for (index, payload) in payloads.iter().enumerate() {
        let id = format!("s{index}");
        assert_eq!(read_values(&node, &id)?, vec![Term::Bin(payload.clone())]);
    }
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[test]
fn big_values_survive_a_crash_and_go_to_disk_again() -> TestResult {
    let path = directory("big-values-crash")?;
    let payloads: Vec<Vec<u8>> = (0..3)
        .map(|index| value(&format!("crash-{index}"), BIG))
        .collect();
    {
        let node = open_with(&path, config())?;
        for (index, payload) in payloads.iter().enumerate() {
            create(&node, &format!("c{index}"), payload.clone())?;
        }
        wait_for_cold(&path, u64::try_from(3 * BIG)?)?;
    }
    // No snapshot: replay brings the values back from the log, and the end
    // of its round moves them to disk again.
    let before = cold_files(&path)?;
    let node = open_with(&path, config())?;
    wait_for_new_cold(&path, &before, u64::try_from(3 * BIG)?)?;
    for (index, payload) in payloads.iter().enumerate() {
        let id = format!("c{index}");
        assert_eq!(read_values(&node, &id)?, vec![Term::Bin(payload.clone())]);
    }
    let job = claim_one(&node)?;
    let result = value("crash-result", BIG);
    complete(&node, &job, result.clone())?;
    node.snapshot()?;
    drop(node);
    let node = open_with(&path, config())?;
    let finished = String::from_utf8(job.id)?;
    let index: usize = finished.trim_start_matches('c').parse()?;
    let payload = payloads.get(index).cloned().ok_or("no such payload")?;
    assert_eq!(
        read_values(&node, &finished)?,
        vec![Term::Bin(payload), Term::Bin(result)]
    );
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

/// A Flow done before a big value waited long enough in memory never puts
/// it in a value file: its image takes it to disk once, when it finishes.
#[test]
fn a_big_value_of_a_flow_done_at_once_goes_to_disk_once() -> TestResult {
    let path = directory("big-values-at-once")?;
    let node = open_with(
        &path,
        QueueNodeConfig {
            shards: 2,
            snapshot_segments: 0,
            ..QueueNodeConfig::default()
        },
    )?;
    let payload = value("at-once", BIG);
    create(&node, "o", payload.clone())?;
    let job = claim_one(&node)?;
    let result = value("at-once-result", BIG);
    complete(&node, &job, result.clone())?;
    wait_for_cold(&path, u64::try_from(2 * BIG)?)?;
    let stored = cold_bytes(&path)?;
    assert!(
        stored < u64::try_from(3 * BIG)?,
        "{stored} bytes on disk for a {BIG}-byte payload and result"
    );
    assert_eq!(
        read_values(&node, "o")?,
        vec![Term::Bin(payload), Term::Bin(result)]
    );
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

/// A big value of a Flow that waits goes to disk once the delay passes.
#[test]
fn a_waiting_big_value_goes_to_disk_after_the_delay() -> TestResult {
    let path = directory("big-values-waiting")?;
    let delay = Duration::from_millis(800);
    let node = open_with(
        &path,
        QueueNodeConfig {
            value_disk_after: delay,
            ..config()
        },
    )?;
    let payload = value("waiting", BIG);
    let made = Instant::now();
    create(&node, "w", payload.clone())?;
    std::thread::sleep(Duration::from_millis(300));
    let bytes = cold_bytes(&path)?;
    // A busy machine may take longer than the delay to get here.
    if made.elapsed() < delay {
        assert_eq!(bytes, 0, "still in memory");
    }
    wait_for_cold(&path, u64::try_from(BIG)?)?;
    assert_eq!(read_values(&node, "w")?, vec![Term::Bin(payload)]);
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[test]
fn values_up_to_64_kib_stay_in_memory() -> TestResult {
    let path = directory("big-values-small")?;
    let node = open_with(&path, config())?;
    let payload = value("small", 65_536);
    create(&node, "small", payload.clone())?;
    std::thread::sleep(Duration::from_millis(600));
    assert_eq!(cold_bytes(&path)?, 0, "nothing went to disk");
    let flow = get(&node, "small")?;
    assert_eq!(field(&flow, "payload"), Term::Bin(payload));
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[test]
fn a_replaced_payload_on_disk_stays_readable_across_a_rewind_and_a_crash() -> TestResult {
    let path = directory("big-values-replaced")?;
    let (first, second) = (value("first", BIG), value("second", BIG));
    let refs = {
        let node = open_with(&path, config())?;
        run(
            &node,
            "FLOW.CREATE",
            &[
                ("id", Term::text("r")),
                ("type", Term::text("jobs")),
                ("state", Term::text("a")),
                ("partition_key", Term::text("p")),
                ("payload", Term::Bin(first.clone())),
                ("run_at_ms", Term::Int(9_000_000)),
                ("now_ms", Term::Int(1_000)),
            ],
        )?;
        wait_for_cold(&path, u64::try_from(BIG)?)?;
        let old = field(&get(&node, "r")?, "payload_ref");
        // The payload on disk becomes a kept version, and the change's
        // after-image carries it.
        run(
            &node,
            "FLOW.TRANSITION",
            &[
                ("id", Term::text("r")),
                ("partition_key", Term::text("p")),
                ("from_state", Term::text("a")),
                ("to_state", Term::text("b")),
                ("fencing_token", Term::Int(0)),
                ("payload", Term::Bin(second.clone())),
                ("run_at_ms", Term::Int(9_000_000)),
                ("now_ms", Term::Int(1_001)),
            ],
        )?;
        let refs = vec![old, field(&get(&node, "r")?, "payload_ref")];
        assert_eq!(
            mget(&node, &refs)?,
            vec![Term::Bin(first.clone()), Term::Bin(second.clone())]
        );
        let Term::List(events) = run(
            &node,
            "FLOW.HISTORY",
            &[("id", Term::text("r")), ("partition_key", Term::text("p"))],
        )?
        else {
            return Err("history is not a list".into());
        };
        let Some(Term::List(created)) = events.first() else {
            return Err("no first event".into());
        };
        let event = created.first().cloned().unwrap_or(Term::Nil);
        run(
            &node,
            "FLOW.REWIND",
            &[
                ("id", Term::text("r")),
                ("partition_key", Term::text("p")),
                ("to_event", event),
            ],
        )?;
        assert_eq!(read_values(&node, "r")?, vec![Term::Bin(first.clone())]);
        refs
    };
    // Replayed without a snapshot, every version still reads.
    let node = open_with(&path, config())?;
    assert_eq!(read_values(&node, "r")?, vec![Term::Bin(first.clone())]);
    assert_eq!(
        mget(&node, &refs)?,
        vec![Term::Bin(first), Term::Bin(second)]
    );
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[test]
fn an_after_image_names_the_payload_on_disk_and_replay_finds_it() -> TestResult {
    let path = directory("big-values-after-image")?;
    let payload = value("signalled", BIG);
    {
        let node = open_with(&path, config())?;
        create(&node, "g", payload.clone())?;
        wait_for_cold(&path, u64::try_from(BIG)?)?;
        claim_one(&node)?;
        // A signal changes the running Flow, not its payload: its
        // after-image names the payload the Flow has.
        let signalled = run(
            &node,
            "FLOW.SIGNAL",
            &[
                ("id", Term::text("g")),
                ("signal", Term::text("go")),
                ("partition_key", Term::text("p")),
            ],
        )?;
        assert_eq!(signalled, Term::text("OK"));
        assert_eq!(read_values(&node, "g")?, vec![Term::Bin(payload.clone())]);
    }
    assert_eq!(
        copies(&log_bytes(&path)?, &payload),
        1,
        "logged by its create only"
    );
    let node = open_with(&path, config())?;
    assert_eq!(read_values(&node, "g")?, vec![Term::Bin(payload)]);
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

/// Every log file's bytes.
fn log_bytes(path: &Path) -> TestResult<Vec<u8>> {
    let mut bytes = Vec::new();
    for entry in std::fs::read_dir(path.join("log"))? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            bytes.extend(std::fs::read(entry.path())?);
        }
    }
    Ok(bytes)
}

/// How many times `value` appears in `bytes`.
fn copies(bytes: &[u8], value: &[u8]) -> usize {
    bytes
        .windows(value.len())
        .filter(|window| *window == value)
        .count()
}

/// The values `refs` name, read in full.
fn mget(node: &QueueNode, refs: &[Term]) -> TestResult<Vec<Term>> {
    let max_bytes = ("max_bytes", Term::Int(i64::try_from(2 * BIG)?));
    match run(
        node,
        "FLOW.VALUE.MGET",
        &[("refs", Term::List(refs.to_vec())), max_bytes],
    )? {
        Term::List(values) => Ok(values),
        other => Err(format!("refs read as {other:?}").into()),
    }
}

/// Waits until files not among `before` hold at least `bytes`, then for the
/// shards to take the writer's answers.
fn wait_for_new_cold(path: &Path, before: &[std::ffi::OsString], bytes: u64) -> TestResult {
    let deadline = Instant::now() + Duration::from_secs(10);
    while new_cold_bytes(path, before)? < bytes {
        if Instant::now() > deadline {
            return Err(format!("new cold files hold under {bytes} bytes").into());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(600));
    Ok(())
}
