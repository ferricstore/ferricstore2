//! A follower's snapshots write each finished Flow once (ADR-022): later
//! snapshots name the parts that hold them instead of writing them again,
//! a member that led (and counted no Flows for its own snapshots) writes
//! every one once it follows, and a member restarted from such a snapshot
//! has every Flow.

use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::time::{Duration, Instant};

use wf_application::commands::queue::{MemberRole, QueueService};
use wf_node::composition::{QueueNode, QueueNodeConfig, Replica};
use wf_storage::log::GroupLogLimits;

use super::replica::{MEMBERS, assert_states, batch, config, peers, serving};
use super::{TestResult, call, directory};

/// Finished Flows each test makes: with one shard per member, more than a
/// part's worth (64) reaches a snapshot.
const FINISHED: usize = 200;

/// Opens member `id` with one shard; a follower snapshots every 20
/// entries and keeps no log behind its snapshot.
fn open(path: &Path, id: u64, peers: &BTreeMap<u64, SocketAddr>) -> TestResult<QueueNode> {
    let address = peers.get(&id).ok_or("unknown member")?;
    let replica = Replica {
        id,
        peers: peers
            .iter()
            .map(|(id, address)| (*id, address.to_string()))
            .collect(),
        voter: true,
        listener: TcpListener::bind(address)?,
        snapshot_every: 20,
        keep_logs: 0,
        max_frame_bytes: wf_consensus::group::MAX_FRAME_BYTES,
    };
    let config = QueueNodeConfig {
        shards: 1,
        log: GroupLogLimits {
            max_segment_bytes: 4_096,
            ..config().log
        },
        ..config()
    };
    Ok(QueueNode::open_replicated(
        &path.join(format!("n{id}")),
        config,
        replica,
    )?)
}

fn open_all(
    path: &Path,
    peers: &BTreeMap<u64, SocketAddr>,
) -> TestResult<BTreeMap<u64, QueueNode>> {
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(path, id, peers)?);
    }
    Ok(nodes)
}

/// Member `id`'s newest snapshot file: its id and stored size.
fn newest(path: &Path, id: u64) -> TestResult<Option<(u64, u64)>> {
    let directory = path.join(format!("n{id}")).join("group-snapshots");
    let mut newest = None;
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(number) = name.strip_suffix(".gsnap") else {
            continue;
        };
        let number: u64 = number.parse()?;
        if newest.is_none_or(|(known, _)| number > known) {
            newest = Some((number, entry.metadata()?.len()));
        }
    }
    Ok(newest)
}

/// Writes small batches through `leader` until member `id` keeps a
/// snapshot newer than `after`; returns it.
fn snapshot_after(
    path: &Path,
    (id, leader): (u64, &QueueNode),
    after: u64,
) -> TestResult<(u64, u64)> {
    let until = Instant::now() + Duration::from_secs(60);
    let mut round = 0;
    while Instant::now() < until {
        if let Some(found) = newest(path, id)?.filter(|(number, _)| *number > after) {
            return Ok(found);
        }
        batch(leader, &format!("tick{after}-{round}-"), 5, 0)?;
        round += 1;
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(format!("member {id} took no snapshot after {after}").into())
}

/// How many of `ids` snapshot file `stored` holds, as records carry an id:
/// a `u32` length, then its bytes.
fn held(stored: &[u8], ids: &[String]) -> usize {
    ids.iter()
        .filter(|id| {
            let mut encoded = u32::try_from(id.len()).unwrap_or(0).to_be_bytes().to_vec();
            encoded.extend_from_slice(id.as_bytes());
            stored
                .windows(encoded.len())
                .any(|window| window == encoded.as_slice())
        })
        .count()
}

#[test]
fn a_follower_s_snapshot_writes_only_the_flows_finished_since_its_last() -> TestResult {
    let path = directory("replica-parts")?;
    let peers = peers()?;
    let mut nodes = open_all(&path, &peers)?;
    let a = serving(&nodes, "probe-a")?;
    let follower = MEMBERS
        .iter()
        .copied()
        .find(|id| *id != a)
        .ok_or("no follower")?;
    let leader = nodes.get(&a).ok_or("no leader")?;
    let completed = batch(leader, "f-", FINISHED, FINISHED)?;
    assert_eq!(completed.len(), FINISHED);
    let start = newest(&path, follower)?.map_or(0, |(number, _)| number);
    // The first snapshot after the batch may still hold some Flows in
    // memory; by the third, every one is finished on disk, in parts.
    let first = snapshot_after(&path, (follower, leader), start)?;
    let second = snapshot_after(&path, (follower, leader), first.0)?;
    let third = snapshot_after(&path, (follower, leader), second.0)?;
    let stored = std::fs::read(
        path.join(format!("n{follower}"))
            .join("group-snapshots")
            .join(format!("{:020}.gsnap", third.0)),
    )?;
    let held = held(&stored, &completed);
    // Fewer than 64 finished Flows of a shard and removal hour since its
    // last part stay in the snapshot itself: at most 63, by two hours should
    // the test cross one.
    assert!(
        held <= 63 * 2,
        "the follower's snapshot file ({} bytes) holds {held} of the {FINISHED} finished Flows again",
        third.1
    );
    // Restarted, the follower restores every Flow from that snapshot: its
    // log behind it is gone.
    drop(nodes.remove(&follower));
    nodes.insert(follower, open(&path, follower, &peers)?);
    std::thread::sleep(Duration::from_secs(1));
    drop(nodes.remove(&a));
    let led = serving(&nodes, "probe-b")?;
    assert_states(
        nodes.get(&led).ok_or("no leader")?,
        "f-",
        FINISHED,
        &completed,
    )?;
    Ok(())
}

#[test]
fn a_member_that_led_writes_every_finished_flow_once_it_follows() -> TestResult {
    let path = directory("replica-parts-led")?;
    let peers = peers()?;
    let mut nodes = open_all(&path, &peers)?;
    let a = serving(&nodes, "probe-a")?;
    let completed = batch(nodes.get(&a).ok_or("no leader")?, "g-", FINISHED, FINISHED)?;
    assert_eq!(completed.len(), FINISHED);
    // A finished these while it led; demoted, it follows as a replica and
    // takes snapshots of its own.
    let demoted = nodes.get(&a).ok_or("no leader")?;
    call(|reply| demoted.change_role(a, MemberRole::Replica, reply))??;
    let until = Instant::now() + Duration::from_secs(20);
    let mut led = a;
    while led == a && Instant::now() < until {
        led = serving(&nodes, "probe-b")?;
    }
    assert_ne!(led, a, "leadership moved on");
    let leader = nodes.get(&led).ok_or("no leader")?;
    let start = newest(&path, a)?.map_or(0, |(number, _)| number);
    let first = snapshot_after(&path, (a, leader), start)?;
    snapshot_after(&path, (a, leader), first.0)?;
    // Restarted from its snapshot (its log behind it is gone), it reads
    // every Flow.
    drop(nodes.remove(&a));
    nodes.insert(a, open(&path, a, &peers)?);
    std::thread::sleep(Duration::from_secs(1));
    assert_states(nodes.get(&a).ok_or("no a")?, "g-", FINISHED, &completed)?;
    Ok(())
}
