//! A leader that keeps leading trims its log (ADR-018 phase 3): it takes a
//! follower's snapshot as its own and drops its log behind it, so its log
//! stays bounded on disk and in memory; a member that log no longer
//! reaches installs the leader's snapshot, and the leader restarts from it.
//! A follower keeps a smaller window of its log in memory (ADR-024), and one
//! that took over as leader brings a lagging member up all the same, from
//! its log or from its snapshot.

use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::time::{Duration, Instant};

use wf_application::commands::queue::{CreateFlows, NewFlow, QueueService};
use wf_node::composition::{QueueNode, QueueNodeConfig, Replica};
use wf_storage::log::GroupLogLimits;

use super::replica::{MEMBERS, assert_states, batch, config, peers, refused, serving, snapshotted};
use super::{TestResult, call, directory};

/// Opens member `id`: a follower snapshots every 20 entries, and the log
/// starts a segment every 4 KiB, so a trimmed log drops whole segments.
fn open(path: &Path, id: u64, peers: &BTreeMap<u64, SocketAddr>) -> TestResult<QueueNode> {
    open_framed(path, id, peers, wf_consensus::group::MAX_FRAME_BYTES)
}

/// As `open`, with frames between members of at most `max_frame_bytes`.
pub(super) fn open_framed(
    path: &Path,
    id: u64,
    peers: &BTreeMap<u64, SocketAddr>,
    max_frame_bytes: u32,
) -> TestResult<QueueNode> {
    open_member(path, id, peers, (20, max_frame_bytes), None)
}

/// As `open_framed`, a follower snapshotting every `snapshot_every` entries
/// (none with 0) and keeping `window` bytes of its log in memory.
fn open_windowed(
    path: &Path,
    id: u64,
    peers: &BTreeMap<u64, SocketAddr>,
    (snapshot_every, window): (u64, usize),
) -> TestResult<QueueNode> {
    let frame = wf_consensus::group::MAX_FRAME_BYTES;
    open_member(path, id, peers, (snapshot_every, frame), Some(window))
}

fn open_member(
    path: &Path,
    id: u64,
    peers: &BTreeMap<u64, SocketAddr>,
    (snapshot_every, max_frame_bytes): (u64, u32),
    follower_log_window: Option<usize>,
) -> TestResult<QueueNode> {
    let address = peers.get(&id).ok_or("unknown member")?;
    let replica = Replica {
        id,
        peers: peers
            .iter()
            .map(|(id, address)| (*id, address.to_string()))
            .collect(),
        voter: true,
        listener: TcpListener::bind(address)?,
        snapshot_every,
        keep_logs: 0,
        max_frame_bytes,
    };
    let config = QueueNodeConfig {
        log: GroupLogLimits {
            max_segment_bytes: 4_096,
            ..config().log
        },
        follower_log_window: follower_log_window.unwrap_or(config().follower_log_window),
        ..config()
    };
    Ok(QueueNode::open_replicated(
        &path.join(format!("n{id}")),
        config,
        replica,
    )?)
}

/// Member `id`'s log segments, by number.
pub(super) fn segments(path: &Path, id: u64) -> TestResult<Vec<String>> {
    let mut names = Vec::new();
    for entry in std::fs::read_dir(path.join(format!("n{id}")).join("group"))? {
        names.push(entry?.file_name().to_string_lossy().into_owned());
    }
    names.sort();
    Ok(names)
}

/// Whether member `id` keeps a snapshot and no longer keeps log segment
/// `first`.
fn trimmed(path: &Path, id: u64, first: &str) -> TestResult<bool> {
    let member = path.join(format!("n{id}"));
    let kept = std::fs::read_dir(member.join("group-snapshots"))?
        .next()
        .is_some();
    let dropped = segments(path, id)?
        .first()
        .is_none_or(|segment| segment.as_str() > first);
    Ok(kept && dropped)
}

/// Creates five Flows at a time through `node`, member `id`, until it
/// keeps a snapshot and dropped log segment `first`: its snapshots follow
/// its followers', which follow the entries they apply, so how many
/// entries that takes depends on how the rounds were cut.
pub(super) fn trim(path: &Path, (id, node): (u64, &QueueNode), first: &str) -> TestResult {
    let until = Instant::now() + Duration::from_secs(30);
    let mut round = 0;
    while Instant::now() < until {
        if trimmed(path, id, first)? {
            return Ok(());
        }
        batch(node, &format!("more{round}-"), 5, 0)?;
        round += 1;
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(format!(
        "member {id} keeps no snapshot or still keeps {first}: {:?}",
        segments(path, id)?
    )
    .into())
}

#[test]
fn a_leader_that_keeps_leading_trims_its_log() -> TestResult {
    let path = directory("replica-trim")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let a = serving(&nodes, "probe-a")?;
    let first = segments(&path, a)?.first().cloned().ok_or("no segment")?;
    let mut followers = MEMBERS.iter().copied().filter(|id| *id != a);
    let (b, c) = (
        followers.next().ok_or("no b")?,
        followers.next().ok_or("no c")?,
    );
    // C misses the first batch; B snapshots it as it follows.
    drop(nodes.remove(&c));
    let one = batch(nodes.get(&a).ok_or("no a")?, "t1-", 60, 10)?;
    // A leads throughout, yet keeps a snapshot and drops its log behind it.
    trim(&path, (a, nodes.get(&a).ok_or("no a")?), &first)?;
    // A's log no longer reaches C, so C installs A's snapshot.
    nodes.insert(c, open(&path, c, &peers)?);
    snapshotted(&path, c)?;
    // Without B, A and C take a second batch.
    drop(nodes.remove(&b));
    let led = serving(&nodes, "probe-b")?;
    let two = batch(nodes.get(&led).ok_or("no leader")?, "t2-", 10, 2)?;
    // Without A, only C has the second batch, so C leads with all of both.
    drop(nodes.remove(&a));
    nodes.insert(b, open(&path, b, &peers)?);
    let led = serving(&nodes, "probe-c")?;
    assert_eq!(led, c);
    let completed: Vec<String> = one.into_iter().chain(two).collect();
    assert_eq!(completed.len(), 12);
    let leader = nodes.get(&c).ok_or("no c")?;
    assert_states(leader, "t1-", 60, &completed)?;
    assert_states(leader, "t2-", 10, &completed)?;
    // A restarts from the snapshot it took and its log; without C, A and B
    // serve everything.
    nodes.insert(a, open(&path, a, &peers)?);
    std::thread::sleep(Duration::from_secs(1));
    drop(nodes.remove(&c));
    let led = serving(&nodes, "probe-d")?;
    let leader = nodes.get(&led).ok_or("no leader")?;
    assert_states(leader, "t1-", 60, &completed)?;
    assert_states(leader, "t2-", 10, &completed)?;
    Ok(())
}

/// A payload that makes the entries' bytes dwarf everything else a log
/// keeps in memory.
const PAYLOAD_BYTES: usize = 8 * 1024;

/// Creates Flows `prefix0..` through `node`, five a round, each with
/// [`PAYLOAD_BYTES`] of payload.
fn create_big(node: &QueueNode, prefix: &str, count: usize) -> TestResult {
    let indexes: Vec<usize> = (0..count).collect();
    for round in indexes.chunks(5) {
        let request = CreateFlows {
            flow_type: b"jobs".to_vec(),
            state: b"queued".to_vec(),
            run_at_ms: None,
            priority: 0,
            flows: round
                .iter()
                .map(|index| NewFlow {
                    id: format!("{prefix}{index}").into_bytes(),
                    partition: None,
                    payload: Some(vec![b'p'; PAYLOAD_BYTES]),
                })
                .collect(),
        };
        call(|reply| node.create(request, reply))?.map_err(|error| refused(node, &error))?;
    }
    Ok(())
}

/// Waits until `follower`'s log keeps at most a quarter of the bytes
/// `leader`'s does, and some; both are returned.
fn evicted(leader: &QueueNode, follower: &QueueNode) -> TestResult<(usize, usize)> {
    let until = Instant::now() + Duration::from_secs(20);
    let mut seen = (0, 0);
    while Instant::now() < until {
        seen = (
            leader
                .log_memory_bytes()
                .ok_or("a node that is not replicated")?,
            follower
                .log_memory_bytes()
                .ok_or("a node that is not replicated")?,
        );
        if seen.0 > 0 && seen.1.saturating_mul(4) <= seen.0 {
            return Ok(seen);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Err(format!(
        "the leader's log keeps {} bytes, the follower's {}",
        seen.0, seen.1
    )
    .into())
}

/// A follower whose window is one byte drops every entry it applied from
/// memory; once it leads, it keeps what it appends, and a member it has to
/// bring up reads the entries it dropped from its log.
#[test]
fn an_evicted_follower_that_becomes_leader_brings_a_lagging_member_up_from_its_log() -> TestResult {
    let path = directory("replica-window-log")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open_windowed(&path, id, &peers, (0, 1))?);
    }
    let a = serving(&nodes, "probe-a")?;
    let mut followers = MEMBERS.iter().copied().filter(|id| *id != a);
    let (b, c) = (
        followers.next().ok_or("no b")?,
        followers.next().ok_or("no c")?,
    );
    // C misses the first batch; B applies it and drops it from memory,
    // while A, which leads, keeps what it appends.
    drop(nodes.remove(&c));
    create_big(nodes.get(&a).ok_or("no a")?, "e1-", 100)?;
    let (_, before) = evicted(nodes.get(&a).ok_or("no a")?, nodes.get(&b).ok_or("no b")?)?;
    // Without A, only B has the batch, so B leads once C is back, and C
    // needs the entries B no longer keeps in memory.
    drop(nodes.remove(&a));
    nodes.insert(c, open_windowed(&path, c, &peers, (0, 1))?);
    let led = serving(&nodes, "probe-b")?;
    assert_eq!(led, b);
    // A second batch commits with B and C only once C holds the first.
    create_big(nodes.get(&b).ok_or("no b")?, "e2-", 100)?;
    let after = nodes.get(&b).ok_or("no b")?.log_memory_bytes();
    assert!(
        after.is_some_and(|after| after > before.saturating_mul(4)),
        "B kept {before} bytes as a follower and {after:?} after it led"
    );
    // Without B, A has the first batch and C both: C leads and A is
    // brought up from C's log.
    drop(nodes.remove(&b));
    nodes.insert(a, open_windowed(&path, a, &peers, (0, 1))?);
    let led = serving(&nodes, "probe-c")?;
    assert_eq!(led, c);
    let leader = nodes.get(&c).ok_or("no c")?;
    assert_states(leader, "e1-", 100, &[])?;
    assert_states(leader, "e2-", 100, &[])?;
    Ok(())
}

/// Waits until member `id` keeps a snapshot and no longer keeps log
/// segment `first`.
fn wait_trimmed(path: &Path, id: u64, first: &str) -> TestResult {
    let until = Instant::now() + Duration::from_secs(20);
    while Instant::now() < until {
        if trimmed(path, id, first)? {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Err(format!("member {id} still keeps {first}: {:?}", segments(path, id)?).into())
}

/// As above, with the entries the new leader would send gone from its log
/// behind its own snapshot: the lagging member installs the snapshot.
#[test]
fn an_evicted_follower_that_becomes_leader_falls_back_to_its_snapshot_for_a_lagging_member()
-> TestResult {
    let path = directory("replica-window-snapshot")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open_windowed(&path, id, &peers, (40, 1))?);
    }
    let a = serving(&nodes, "probe-a")?;
    let mut followers = MEMBERS.iter().copied().filter(|id| *id != a);
    let (b, c) = (
        followers.next().ok_or("no b")?,
        followers.next().ok_or("no c")?,
    );
    let first = segments(&path, b)?.first().cloned().ok_or("no segment")?;
    // C misses the first batch; B snapshots after 40 entries and drops its
    // log behind the snapshot, and keeps none of the entries since in memory
    // but the last.
    drop(nodes.remove(&c));
    create_big(nodes.get(&a).ok_or("no a")?, "w1-", 300)?;
    snapshotted(&path, b)?;
    wait_trimmed(&path, b, &first)?;
    let kept = nodes.get(&b).ok_or("no b")?.log_memory_bytes();
    assert!(
        kept.is_some_and(|kept| kept <= 4 * 5 * PAYLOAD_BYTES),
        "B keeps {kept:?} bytes of its log in memory"
    );
    // Without A, only B has the batch, and C needs B's snapshot.
    drop(nodes.remove(&a));
    nodes.insert(c, open_windowed(&path, c, &peers, (40, 1))?);
    let led = serving(&nodes, "probe-b")?;
    assert_eq!(led, b);
    create_big(nodes.get(&b).ok_or("no b")?, "w2-", 20)?;
    snapshotted(&path, c)?;
    // Without B, A lacks the second batch, so C leads with all of it.
    drop(nodes.remove(&b));
    nodes.insert(a, open_windowed(&path, a, &peers, (40, 1))?);
    let led = serving(&nodes, "probe-c")?;
    assert_eq!(led, c);
    let leader = nodes.get(&c).ok_or("no c")?;
    assert_states(leader, "w1-", 300, &[])?;
    assert_states(leader, "w2-", 20, &[])?;
    Ok(())
}
