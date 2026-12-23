//! A member's backup of itself (ADR-052): any moment since its first base
//! opens as a node of its own with everything acknowledged by then, whichever
//! member wrote it and whatever its group let go of since.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::QueueService;
use wf_node::composition::{BackupConfig, QueueNode, QueueNodeConfig};
use wf_node::settings::{At, Verb};
use wf_node::verbs;
use wf_storage::backup::{Backup, Backups, Moment, identity};
use wf_storage::log::GroupLogLimits;
use wf_test_support::ports::loopback;

use super::backup::{busy, create_released_flow, get, now, places, records, soon, to, work};
use super::replica::{MEMBERS, config, peers, replica, serving};
use super::{TestResult, call, claim, create, open_with};

type Peers = BTreeMap<u64, SocketAddr>;

/// Small segments, so a member lets go of its log all the time.
fn small() -> QueueNodeConfig {
    QueueNodeConfig {
        log: GroupLogLimits {
            max_segment_bytes: 8_192,
            ..config().log
        },
        ..config()
    }
}

/// Opens member `id`, which snapshots every 20 entries and backs itself up.
fn open(data: &Path, id: u64, peers: &Peers, backup: BackupConfig) -> TestResult<QueueNode> {
    let replica = replica(id, peers, (20, true))?;
    let data = member(data, id);
    Ok(QueueNode::open_replicated_backed_up(
        &data,
        small(),
        replica,
        backup,
    )?)
}

fn member(data: &Path, id: u64) -> PathBuf {
    data.join(format!("n{id}"))
}

/// A new base as soon as there is a newer snapshot.
fn often(backups: &Path) -> BackupConfig {
    BackupConfig {
        base_every: Duration::from_millis(50),
        ..to(backups)
    }
}

/// The backup of the data directory `data`.
fn backup(backups: &Path, data: &Path) -> TestResult<Backup> {
    let id = identity(data)?.ok_or("the directory has no id")?;
    Ok(Backups::open(backups)?.only(Some(&id))?)
}

/// A Flow of a type of its own, so that there is something to back up.
fn tick(node: &QueueNode, name: &str) -> TestResult {
    let options = Term::Map(vec![
        (b"id".to_vec(), Term::text(name)),
        (b"type".to_vec(), Term::text("ticks")),
    ]);
    let command = flow::parse("FLOW.CREATE", &options)?;
    call(|reply| node.execute(command, reply))??;
    Ok(())
}

/// The first moment after this one that the backup of `data` holds, `leader`
/// getting a Flow now and then as [`super::backup::reached`] has it.
fn reached(leader: &QueueNode, backups: &Path, data: &Path) -> TestResult<Moment> {
    let time = now()?;
    let mut at = 0;
    soon("the member's backup reaches the moment", || {
        if at % 20 == 0 {
            tick(leader, &format!("tick-{time}-{at}"))?;
        }
        at += 1;
        let moment = backup(backups, data)?.moment(None)?;
        Ok((moment.time > time).then_some(moment))
    })
}

/// Has `leader` take one Flow after another until `done`. A member snapshots
/// every 20 entries, but how long that takes is up to its disk: no fixed amount
/// of work is sure to end with one.
fn until(leader: &QueueNode, what: &str, mut done: impl FnMut() -> TestResult<bool>) -> TestResult {
    let time = now()?;
    let mut at = 0;
    soon(what, || {
        tick(leader, &format!("until-{time}-{at}"))?;
        at += 1;
        Ok(done()?.then_some(()))
    })
}

/// Restores the backup of `data` as it was at `at`, or last, into `target`,
/// as an operator does, and opens it as a node of its own.
fn restored(backups: &Path, data: &Path, at: Option<u64>, target: &Path) -> TestResult<QueueNode> {
    let said = verbs::perform(&Verb::Restore {
        from: backups.to_path_buf(),
        data_dir: target.to_path_buf(),
        at: at.map(At),
        node: identity(data)?,
    })?;
    assert!(said.starts_with("Restored data directory"), "{said}");
    open_with(target, busy())
}

fn started(data: &Path, peers: &Peers, backup: &BackupConfig) -> TestResult<Nodes> {
    let mut nodes = BTreeMap::new();
    for id in peers.keys() {
        nodes.insert(*id, open(data, *id, peers, backup.clone())?);
    }
    Ok(nodes)
}

type Nodes = BTreeMap<u64, QueueNode>;

fn leader(nodes: &Nodes, probe: &str) -> TestResult<u64> {
    serving(nodes, probe)
}

/// The oldest and the newest segment of the member's log in `data`.
fn segments(data: &Path) -> TestResult<(u64, u64)> {
    let all: Vec<u64> = std::fs::read_dir(data.join("group"))?
        .filter_map(|entry| {
            let name = entry.ok()?.file_name().into_string().ok()?;
            name.strip_suffix(".wfgl")?.parse().ok()
        })
        .collect();
    all.iter()
        .min()
        .zip(all.iter().max())
        .map(|(oldest, newest)| (*oldest, *newest))
        .ok_or_else(|| "no segment".into())
}

#[test]
fn every_moment_of_every_member_opens_as_a_node_of_its_own() -> TestResult {
    let (data, backups, root) = places("group-backup-moments")?;
    let peers = peers()?;
    let nodes = started(&data, &peers, &often(&backups))?;
    let led = leader(&nodes, "probe")?;
    let node = nodes.get(&led).ok_or("the leader")?;
    let mut all = Vec::new();
    let mut moments = Vec::new();
    for step in 0..3 {
        all.extend(work(node, &format!("s{step}-"), 60)?);
        let expected = records(node, &all)?;
        for id in MEMBERS {
            let moment = reached(node, &backups, &member(&data, id))?;
            moments.push((id, step, moment.time, all.clone(), expected.clone()));
        }
        // So the moments of the next step rest on another base.
        for id in MEMBERS {
            let data = member(&data, id);
            until(node, "the member takes another base", || {
                Ok(backup(&backups, &data)?.bases().len() > step + 1)
            })?;
        }
    }
    for id in MEMBERS {
        until(node, "the member lets go of its log", || {
            Ok(segments(&member(&data, id))?.0 > 0)
        })?;
    }
    drop(nodes);

    for (id, step, time, ids, before) in &moments {
        let target = root.join(format!("r{id}-{step}"));
        let node = restored(&backups, &member(&data, *id), Some(*time), &target)?;
        assert_eq!(records(&node, ids)?, *before, "member {id}, moment {step}");
        let later = format!("s{}-0", step + 1);
        assert_eq!(get(&node, &later)?, Term::Nil, "a later Flow was there");
        // And it goes on from there.
        assert!(create(&node, &[&later])?.iter().all(Result::is_ok));
        assert_ne!(claim(&node, 5)?, []);
        // Nothing of the group is left in it.
        assert!(!target.join("group-snapshots").exists());
        drop(node);
        assert_eq!(records(&open_with(&target, busy())?, ids)?.len(), ids.len());
    }
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_member_that_got_a_snapshot_starts_anew_and_keeps_its_earlier_moments() -> TestResult {
    let (data, backups, root) = places("group-backup-gap")?;
    let peers = peers()?;
    let config = to(&backups);
    let mut nodes = started(&data, &peers, &config)?;
    let led = leader(&nodes, "probe")?;
    let away = *peers.keys().find(|id| **id != led).ok_or("a follower")?;
    let ids = work(nodes.get(&led).ok_or("the leader")?, "early-", 30)?;
    let early = {
        let node = nodes.get(&led).ok_or("the leader")?;
        let before = records(node, &ids)?;
        let moment = reached(node, &backups, &member(&data, away))?;
        (moment, before)
    };
    drop(nodes.remove(&away));
    let mut all = ids.clone();
    {
        let node = nodes.get(&led).ok_or("the leader")?;
        all.extend(work(node, "away-", 60)?);
        // Whatever the member has of the log, the others let go of.
        for id in nodes.keys() {
            let data = member(&data, *id);
            let (_, newest) = segments(&data)?;
            until(node, "the others let go of the log", || {
                Ok(segments(&data)?.0 > newest)
            })?;
        }
    }
    nodes.insert(away, open(&data, away, &peers, config)?);
    let node = nodes.get(&led).ok_or("the leader")?;
    let expected = records(node, &all)?;
    let late = reached(node, &backups, &member(&data, away))?;
    let first = early.0.base.member.ok_or("a member's base")?;
    let second = late.base.member.ok_or("a member's base")?;
    assert!(second.entry > first.entry, "{second:?} after {first:?}");
    drop(nodes);

    let data = member(&data, away);
    let node = restored(&backups, &data, Some(early.0.time), &root.join("early"))?;
    assert_eq!(records(&node, &ids)?, early.1);
    assert_eq!(get(&node, "away-0")?, Term::Nil);
    drop(node);
    let node = restored(&backups, &data, Some(late.time), &root.join("late"))?;
    assert_eq!(records(&node, &all)?, expected);
    drop(node);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_member_cut_off_adds_no_moment_and_goes_on_once_it_is_back() -> TestResult {
    let (data, backups, root) = places("group-backup-cut-off")?;
    let peers = peers()?;
    let config = to(&backups);
    let mut nodes = started(&data, &peers, &config)?;
    let led = leader(&nodes, "probe")?;
    let node = nodes.get(&led).ok_or("the leader")?;
    let ids = work(node, "a-", 30)?;
    reached(node, &backups, &member(&data, led))?;
    let others: Vec<u64> = peers.keys().copied().filter(|id| *id != led).collect();
    for id in &others {
        drop(nodes.remove(id));
    }
    let node = nodes.get(&led).ok_or("the member")?;
    let standing = |node: &QueueNode| node.measure().backup.ok_or("no backup");
    soon("the member says that its backup fails", || {
        Ok(standing(node)?.failing.then_some(()))
    })?;
    let stood = standing(node)?.copied.ok_or("no moment")?;
    let last = backup(&backups, &member(&data, led))?.moment(None)?;
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(standing(node)?.copied, Some(stood));
    let still = backup(&backups, &member(&data, led))?.moment(None)?;
    assert_eq!(still, last, "a moment the group did not agree to");
    for id in &others {
        nodes.insert(*id, open(&data, *id, &peers, config.clone())?);
    }
    leader(&nodes, "back")?;
    let node = nodes.get(&led).ok_or("the member")?;
    soon("the member's backup goes on", || {
        let standing = standing(node)?;
        Ok((!standing.failing && standing.copied > Some(stood)).then_some(()))
    })?;
    let now = backup(&backups, &member(&data, led))?.moment(None)?;
    assert_eq!(now.base.id, last.base.id, "the same backup went on");
    drop(nodes);
    let node = restored(&backups, &member(&data, led), None, &root.join("restored"))?;
    for id in &ids {
        assert_ne!(get(&node, id)?, Term::Nil, "{id}");
    }
    drop(node);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_member_that_stops_or_restarts_goes_on_with_its_backup() -> TestResult {
    let (data, backups, root) = places("group-backup-restart")?;
    let peers = Peers::from([(7, loopback()?)]);
    let slow = BackupConfig {
        sync: Duration::from_millis(300),
        ..often(&backups)
    };
    let mut all = Vec::new();
    let mut id = None;
    for round in 0..3 {
        let nodes = started(&data, &peers, &slow)?;
        leader(&nodes, &format!("probe-{round}"))?;
        let node = nodes.get(&7).ok_or("the member")?;
        reached(node, &backups, &member(&data, 7))?;
        all.extend(work(node, &format!("r{round}-"), 30)?);
        let expected = records(node, &all)?;
        // A clean stop leaves the last change in the backup.
        drop(nodes);
        let now = identity(&member(&data, 7))?;
        assert_eq!(
            *id.get_or_insert_with(|| now.clone()),
            now,
            "the backup's id"
        );
        let target = root.join(format!("restored-{round}"));
        let node = restored(&backups, &member(&data, 7), None, &target)?;
        assert_eq!(records(&node, &all)?, expected, "after round {round}");
    }
    assert_eq!(Backups::open(&backups)?.ids().len(), 1);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// A member that founded its group holds a snapshot of the first entry, 0,
/// which a base names like no snapshot; its backup has the data all the same.
#[test]
fn a_founded_group_s_backup_holds_what_it_was_founded_with() -> TestResult {
    let (data, backups, root) = places("group-backup-founded")?;
    let ids = {
        let node = open_with(&member(&data, 7), busy())?;
        work(&node, "lone-", 30)?
    };
    let peers = Peers::from([(7, loopback()?)]);
    let nodes = started(&data, &peers, &often(&backups))?;
    leader(&nodes, "probe")?;
    let node = nodes.get(&7).ok_or("the member")?;
    let all = [ids, work(node, "group-", 30)?].concat();
    let expected = records(node, &all)?;
    let moment = reached(node, &backups, &member(&data, 7))?;
    assert_eq!(moment.base.member.map(|member| member.entry), Some(0));
    assert!(!moment.base.files.is_empty(), "the base has no snapshot");
    drop(nodes);
    let node = restored(&backups, &member(&data, 7), None, &root.join("restored"))?;
    assert_eq!(records(&node, &all)?, expected);
    drop(node);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// The version of the newest snapshot of the lone node in `data`: 19 names
/// the format level its files need, so an older release refuses them.
fn version(data: &Path) -> TestResult<Option<u8>> {
    let newest = std::fs::read_dir(data.join("snapshots"))?
        .filter_map(|entry| Some(entry.ok()?.path()))
        .filter(|path| path.extension().is_some_and(|kind| kind == "snapshot"))
        .max()
        .ok_or("no snapshot")?;
    Ok(std::fs::read(newest)?.get(24).copied())
}

#[test]
fn a_restored_directory_names_the_level_of_what_it_holds() -> TestResult {
    let (data, backups, root) = places("group-backup-level")?;
    let peers = peers()?;
    let nodes = started(&data, &peers, &often(&backups))?;
    let led = leader(&nodes, "probe")?;
    let node = nodes.get(&led).ok_or("the leader")?;
    let away = *peers.keys().find(|id| **id != led).ok_or("a follower")?;
    let data = member(&data, away);
    let raised = call(|reply| node.finalize_upgrade(reply))??;
    raised.map_err(|why| format!("{why:?}"))?;
    // From the entries after the base, then from the snapshot of a later one.
    create_released_flow(node)?;
    let early = reached(node, &backups, &data)?;
    work(node, "more-", 60)?;
    let late = soon("a base from after the release", || {
        let moment = reached(node, &backups, &data)?;
        let from = moment.base.member.map(|member| member.entry);
        Ok((from > early.applied).then_some(moment))
    })?;
    drop(nodes);
    for (name, moment) in [("early", early), ("late", late)] {
        let target = root.join(name);
        let node = restored(&backups, &data, Some(moment.time), &target)?;
        let record = get(&node, "rel-1")?;
        assert_eq!(record.get(b"releases"), Some(&Term::Int(1)), "{name}");
        drop(node);
        assert_eq!(version(&target)?, Some(19), "{name}");
    }
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_member_s_backup_is_listed_and_verified() -> TestResult {
    let (data, backups, root) = places("group-backup-verify")?;
    let peers = Peers::from([(7, loopback()?)]);
    let nodes = started(&data, &peers, &to(&backups))?;
    leader(&nodes, "probe")?;
    let node = nodes.get(&7).ok_or("the member")?;
    work(node, "v-", 30)?;
    let moment = reached(node, &backups, &member(&data, 7))?;
    drop(nodes);
    let from = backups;
    let listed = verbs::perform(&Verb::List { from: from.clone() })?;
    let entry = moment.base.member.ok_or("a member's base")?.entry;
    assert!(
        listed.contains(&format!("member 7 from entry {entry} on")),
        "{listed}"
    );
    let scratch = root.join("scratch");
    let verified = verbs::perform(&Verb::Verify {
        from,
        scratch: scratch.clone(),
        at: Some(At(moment.time)),
        node: None,
    })?;
    assert!(verified.starts_with("The backup is good"), "{verified}");
    assert!(verified.contains("10 leased and 10 finished"), "{verified}");
    assert!(!scratch.exists() || std::fs::read_dir(&scratch)?.next().is_none());
    std::fs::remove_dir_all(root)?;
    Ok(())
}
