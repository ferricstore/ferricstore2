//! A shard's keys (ADR-036): a decision applies and logs its changes, the
//! log replays to the same keys, the sweep forgets expired keys on every
//! member, and snapshot images and exports carry the live ones.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::flow::Term;
use wf_application::commands::kv::{Change, Entry, KvCommand, Value, text};
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::command::Logged;
use super::super::super::image;
use super::super::ShardState;
use super::super::export::Exported;
use crate::supervision::shard::Part;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const NOW: u64 = 1_700_000_000_000;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// A shard on cold files of its own.
fn shard() -> TestResult<ShardState> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let directory = std::env::temp_dir().join(format!(
        "wf-keys-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&directory).map_err(|error| format!("{error:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?);
    Ok(ShardState::new(
        60_000,
        (store, queue, (16 * 1024, Duration::ZERO)),
    ))
}

fn command(line: &str) -> TestResult<KvCommand> {
    let mut words = line.split(' ');
    let name = words.next().unwrap_or_default().to_ascii_uppercase();
    let args: Vec<Term> = words.map(Term::text).collect();
    Ok(text::parse(&name, &args)?)
}

/// Runs `line` at `now`; its reply and what it logged.
fn run(state: &mut ShardState, now: u64, line: &str) -> TestResult<(Term, Vec<Logged>)> {
    let (reply, logged) = state.kv(now, &command(line)?);
    Ok((reply?, logged))
}

fn set(key: &str, value: &str, expires_at: Option<u64>) -> Logged {
    Logged::Key(Change::Set {
        key: key.as_bytes().to_vec(),
        value: Value {
            bytes: value.as_bytes().to_vec(),
            term: false,
        },
        expires_at,
    })
}

fn remove(key: &str) -> Logged {
    Logged::Key(Change::Remove {
        key: key.as_bytes().to_vec(),
    })
}

/// Every key and its entry, in key order.
fn keys(state: &ShardState) -> Vec<(Vec<u8>, Entry)> {
    let mut keys: Vec<(Vec<u8>, Entry)> = state
        .keys()
        .entries()
        .map(|(key, entry)| (key.clone(), entry.clone()))
        .collect();
    keys.sort_by(|left, right| left.0.cmp(&right.0));
    keys
}

#[test]
fn a_decision_applies_and_logs_its_changes() -> TestResult {
    let mut state = shard()?;
    assert_eq!(
        run(&mut state, NOW, "SET k v PX 100")?,
        (Term::text("OK"), vec![set("k", "v", Some(NOW + 100))])
    );
    assert_eq!(
        run(&mut state, NOW, "GET k")?,
        (Term::text("v"), Vec::new())
    );
    // Several changes are one group: all or nothing on replay.
    assert_eq!(
        run(&mut state, NOW, "MSET a 1 b 2")?.1,
        [Logged::Group(vec![
            set("a", "1", None),
            set("b", "2", None)
        ])]
    );
    // A refusal changes and logs nothing.
    let (refused, logged) = state.kv(NOW, &command("INCR k")?);
    assert!(refused.is_err());
    assert_eq!(logged, []);
    assert_eq!(run(&mut state, NOW, "GET k")?.0, Term::text("v"));
    Ok(())
}

#[test]
fn the_log_replays_to_the_same_keys() -> TestResult {
    let mut leader = shard()?;
    let mut follower = shard()?;
    let mut log = Vec::new();
    for line in [
        "SET a 1",
        "SET b 2 PX 500",
        "MSET c 3 d 4",
        "INCRBY a 41",
        "APPEND c x",
        "EXPIRE d 100",
        "PERSIST b",
        "DEL c",
        "GETDEL zz",
    ] {
        log.extend(run(&mut leader, NOW, line)?.1);
    }
    for logged in &log {
        follower.apply(logged)?;
    }
    assert_eq!(keys(&follower), keys(&leader));
    assert_eq!(keys(&leader).len(), 3);
    Ok(())
}

#[test]
fn the_sweep_forgets_expired_keys_earliest_first() -> TestResult {
    let mut state = shard()?;
    for line in [
        "SET a 1 PX 100",
        "SET b 2 PX 200",
        "SET c 3 PX 300",
        "SET kept 4",
        // A later expiry replaces the first in the index.
        "SET moved 5 PX 100",
        "PEXPIRE moved 10000",
        // So does none.
        "SET persisted 6 PX 100",
        "PERSIST persisted",
    ] {
        run(&mut state, NOW, line)?;
    }
    assert_eq!(state.sweep_keys(NOW + 99, 10), []);
    assert_eq!(
        state.sweep_keys(NOW + 250, 1),
        [remove("a")],
        "one removal is its own record"
    );
    assert_eq!(
        state.sweep_keys(NOW + 1000, 10),
        [Logged::Group(vec![remove("b"), remove("c")])]
    );
    let names: Vec<Vec<u8>> = keys(&state).into_iter().map(|(key, _)| key).collect();
    assert_eq!(
        names,
        [b"kept".to_vec(), b"moved".to_vec(), b"persisted".to_vec()]
    );
    // A follower applying the sweep forgets the same keys.
    let mut follower = shard()?;
    for logged in [set("a", "1", Some(NOW + 100)), remove("a"), remove("never")] {
        follower.apply(&logged)?;
    }
    assert_eq!(keys(&follower), []);
    Ok(())
}

#[test]
fn a_snapshot_image_carries_the_live_keys() -> TestResult {
    let mut state = shard()?;
    for line in ["SET a 1", "SET b 2 PX 100", "SET gone 3 PX 10"] {
        run(&mut state, NOW, line)?;
    }
    let captured = state.image(NOW + 50, (1, None)).ok_or("an image")?;
    let decoded = image::decode(&captured.image).ok_or("a decodable image")?;
    let mut restored = decoded.keys;
    restored.sort_by(|left, right| left.0.cmp(&right.0));
    let live: Vec<(Vec<u8>, Entry)> = keys(&state)
        .into_iter()
        .filter(|(key, _)| key != b"gone")
        .collect();
    assert_eq!(restored, live);
    // An image written before keys existed ends without the section.
    let mut empty = shard()?;
    let old = empty.image(NOW, (1, None)).ok_or("an image")?.image;
    let cut = old.get(..old.len() - 8).ok_or("the keys section")?;
    assert_eq!(image::decode(cut).ok_or("an old image")?.keys, []);
    Ok(())
}

#[test]
fn an_export_installs_the_live_keys() -> TestResult {
    let mut leader = shard()?;
    for line in ["SET a 1", "SET b 2 PX 100", "SET gone 3 PX 10"] {
        run(&mut leader, NOW, line)?;
    }
    let mut parts = Vec::new();
    leader
        .export_to(NOW + 50, &mut |exported| match exported {
            Exported::Block(block) | Exported::Framed(block) => {
                parts.push(Part::Block(block));
                true
            }
            Exported::Part(..) | Exported::Reuse(..) => false,
        })
        .ok_or("an export")?;
    parts.push(Part::Commit);
    let mut parts = parts.into_iter();
    let mut follower = shard()?;
    follower
        .install_from(&mut || parts.next())
        .ok_or("an install")?;
    let names: Vec<Vec<u8>> = keys(&follower).into_iter().map(|(key, _)| key).collect();
    assert_eq!(names, [b"a".to_vec(), b"b".to_vec()]);
    assert_eq!(run(&mut follower, NOW + 50, "PTTL b")?.0, Term::Int(50));
    Ok(())
}
