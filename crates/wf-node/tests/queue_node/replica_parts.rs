//! A follower's snapshots write each finished Flow once (ADR-022): later
//! snapshots name the parts that hold them instead of writing them again,
//! a member that led (and counted no Flows for its own snapshots) writes
//! every one once it follows, and a member restarted from such a snapshot
//! has every Flow; the leader fetches only the parts it does not hold
//! (ADR-023).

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
            // The store removes an older snapshot once it keeps a newer
            // one, so a file listed may be gone; callers look again.
            match entry.metadata() {
                Ok(metadata) => newest = Some((number, metadata.len())),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
    Ok(newest)
}

/// Writes a small batch through whichever of `nodes` takes it: under load
/// leadership may move.
fn tick(nodes: &BTreeMap<u64, QueueNode>, prefix: &str) {
    for node in nodes.values() {
        if batch(node, prefix, 5, 0).is_ok() {
            return;
        }
    }
}

/// Writes small batches until member `id` keeps a snapshot newer than
/// `after`; returns it.
fn snapshot_after(
    path: &Path,
    (id, nodes): (u64, &BTreeMap<u64, QueueNode>),
    after: u64,
) -> TestResult<(u64, u64)> {
    let until = Instant::now() + Duration::from_secs(60);
    let mut round = 0;
    while Instant::now() < until {
        if let Some(found) = newest(path, id)?.filter(|(number, _)| *number > after) {
            return Ok(found);
        }
        tick(nodes, &format!("tick{after}-{round}-"));
        round += 1;
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(format!("member {id} took no snapshot after {after}").into())
}

/// Member `id`'s newest snapshot file's bytes: a newer one may replace it
/// as it is read.
fn newest_bytes(path: &Path, id: u64) -> TestResult<Vec<u8>> {
    for _ in 0..20 {
        let (number, _) = newest(path, id)?.ok_or("no snapshot")?;
        let file = path
            .join(format!("n{id}"))
            .join("group-snapshots")
            .join(format!("{number:020}.gsnap"));
        match std::fs::read(file) {
            Ok(bytes) => return Ok(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Err(format!("member {id}'s snapshot kept being replaced").into())
}

/// Every Flow `prefix0..` read through `node` in the state `completed`
/// says, once the member answers reads: one just restarted may not know
/// its leader yet. A Flow in another state still fails at once.
fn eventually_states(node: &QueueNode, prefix: &str, completed: &[String]) -> TestResult {
    let until = Instant::now() + Duration::from_secs(20);
    loop {
        match assert_states(node, prefix, FINISHED, completed) {
            Ok(()) => return Ok(()),
            Err(error) if Instant::now() >= until => return Err(error),
            Err(_) => std::thread::sleep(Duration::from_millis(200)),
        }
    }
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
    let completed = batch(nodes.get(&a).ok_or("no leader")?, "f-", FINISHED, FINISHED)?;
    assert_eq!(completed.len(), FINISHED);
    let start = newest(&path, follower)?.map_or(0, |(number, _)| number);
    // Fewer than 64 finished Flows of a shard and removal hour since its
    // last part stay in the snapshot itself: at most 63, by two hours should
    // the test cross one. So do those whose cold files are not written yet,
    // which on a loaded machine may be all of them for a few snapshots.
    let in_the_file = |after: u64| -> TestResult<(u64, usize)> {
        let (number, _) = snapshot_after(&path, (follower, &nodes), after)?;
        Ok((number, held(&newest_bytes(&path, follower)?, &completed)))
    };
    let until = Instant::now() + Duration::from_secs(60);
    let mut last = in_the_file(start)?;
    while last.1 > 63 * 2 && Instant::now() < until {
        last = in_the_file(last.0)?;
    }
    // The next one names the parts that hold them.
    let (_, held) = in_the_file(last.0)?;
    assert!(
        held <= 63 * 2,
        "the follower's snapshot file holds {held} of the {FINISHED} finished Flows again"
    );
    // Restarted, the follower restores every Flow from that snapshot: its
    // log behind it is gone.
    drop(nodes.remove(&follower));
    nodes.insert(follower, open(&path, follower, &peers)?);
    std::thread::sleep(Duration::from_secs(1));
    drop(nodes.remove(&a));
    let led = serving(&nodes, "probe-b")?;
    eventually_states(nodes.get(&led).ok_or("no leader")?, "f-", &completed)?;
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
    let start = newest(&path, a)?.map_or(0, |(number, _)| number);
    let first = snapshot_after(&path, (a, &nodes), start)?;
    snapshot_after(&path, (a, &nodes), first.0)?;
    // Restarted from its snapshot (its log behind it is gone), it reads
    // every Flow.
    drop(nodes.remove(&a));
    nodes.insert(a, open(&path, a, &peers)?);
    std::thread::sleep(Duration::from_secs(1));
    eventually_states(nodes.get(&a).ok_or("no a")?, "g-", &completed)?;
    Ok(())
}

/// Member `id`'s part files, by name (not those being written).
fn part_files(path: &Path, id: u64) -> TestResult<Vec<String>> {
    let directory = path
        .join(format!("n{id}"))
        .join("group-snapshots")
        .join("parts");
    let Ok(entries) = std::fs::read_dir(directory) else {
        return Ok(Vec::new());
    };
    let mut names = Vec::new();
    for entry in entries {
        let path = entry?.path();
        if path
            .extension()
            .is_some_and(|extension| extension == "part")
        {
            names.push(
                path.file_name()
                    .map(|name| name.to_string_lossy().into_owned())
                    .unwrap_or_default(),
            );
        }
    }
    names.sort();
    Ok(names)
}

/// The leader keeps a follower's snapshot as its own (ADR-023): it fetches
/// the parts it does not hold, names those it does, and its copy is whole.
#[test]
fn a_leader_fetches_only_the_parts_it_does_not_hold() -> TestResult {
    let path = directory("replica-parts-fetch")?;
    let peers = peers()?;
    let mut nodes = open_all(&path, &peers)?;
    let a = serving(&nodes, "probe-a")?;
    let completed = batch(nodes.get(&a).ok_or("no leader")?, "k-", FINISHED, FINISHED)?;
    assert_eq!(completed.len(), FINISHED);
    // The leader's parts after each fetch, until one fetch names again the
    // parts the one before left it (a follower writes a part once enough of
    // the Flows are finished on disk; under load the leader may fetch from
    // the other follower, whose parts it does not hold).
    let kept = |before: &[String], after: &[String]| {
        !before.is_empty() && before.iter().all(|part| after.contains(part))
    };
    let mut last = snapshot_after(&path, (a, &nodes), 0)?;
    let mut fetches = vec![part_files(&path, a)?];
    for _ in 0..10 {
        last = snapshot_after(&path, (a, &nodes), last.0)?;
        let parts = part_files(&path, a)?;
        let again = fetches.last().is_some_and(|before| kept(before, &parts));
        fetches.push(parts);
        if again {
            break;
        }
    }
    let stored = newest_bytes(&path, a)?;
    let held = held(&stored, &completed);
    assert!(
        held <= 63 * 2,
        "the leader's copy ({} bytes) holds {held} of the {FINISHED} finished Flows in place",
        last.1
    );
    assert!(
        fetches
            .iter()
            .zip(fetches.iter().skip(1))
            .any(|(before, after)| kept(before, after)),
        "no fetch kept the parts the leader held: {fetches:?}"
    );
    // Restarted from its copy (its log behind it is gone), it reads every
    // Flow.
    drop(nodes.remove(&a));
    nodes.insert(a, open(&path, a, &peers)?);
    std::thread::sleep(Duration::from_secs(1));
    eventually_states(nodes.get(&a).ok_or("no a")?, "k-", &completed)?;
    Ok(())
}

/// The images in member `id`'s cold files, as they are written there: each
/// record a `u32` length, a `u32` checksum, then the image.
fn cold_images(path: &Path, id: u64) -> TestResult<Vec<Vec<u8>>> {
    let mut images = Vec::new();
    for entry in std::fs::read_dir(path.join(format!("n{id}")).join("cold"))? {
        let mut bytes = std::fs::read(entry?.path())?.into_iter();
        loop {
            let header: Vec<u8> = bytes.by_ref().take(8).collect();
            let Some(length) = header.first_chunk::<4>() else {
                break;
            };
            let length = usize::try_from(u32::from_be_bytes(*length))?;
            images.push(bytes.by_ref().take(length).collect());
        }
    }
    Ok(images)
}

/// Every part file of member `id`, as one run of bytes.
fn part_bytes(path: &Path, id: u64) -> TestResult<Vec<u8>> {
    let mut bytes = Vec::new();
    let parts = path
        .join(format!("n{id}"))
        .join("group-snapshots")
        .join("parts");
    for entry in std::fs::read_dir(parts)? {
        match std::fs::read(entry?.path()) {
            Ok(part) => bytes.extend(part),
            // The store removes a part no snapshot names any more.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(bytes)
}

/// A finished Flow goes into a part as its cold file holds it: the export
/// copies the image a snapshot needs instead of reading it back into a
/// Flow and encoding that again, the most of a follower's snapshot work.
#[test]
fn a_part_holds_finished_flows_as_their_cold_files_do() -> TestResult {
    let path = directory("replica-parts-cold")?;
    let peers = peers()?;
    let nodes = open_all(&path, &peers)?;
    let a = serving(&nodes, "probe-a")?;
    let follower = MEMBERS
        .iter()
        .copied()
        .find(|id| *id != a)
        .ok_or("no follower")?;
    batch(nodes.get(&a).ok_or("no leader")?, "c-", FINISHED, FINISHED)?;
    let start = newest(&path, follower)?.map_or(0, |(number, _)| number);
    let first = snapshot_after(&path, (follower, &nodes), start)?;
    let second = snapshot_after(&path, (follower, &nodes), first.0)?;
    snapshot_after(&path, (follower, &nodes), second.0)?;
    let parts = part_bytes(&path, follower)?;
    let images = cold_images(&path, follower)?;
    let copied = images
        .iter()
        .filter(|image| {
            parts
                .windows(image.len())
                .any(|window| window == image.as_slice())
        })
        .count();
    assert!(
        copied >= 64,
        "{copied} of {} cold images are in the parts ({} bytes)",
        images.len(),
        parts.len()
    );
    Ok(())
}
