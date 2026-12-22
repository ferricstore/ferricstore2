//! The members' containers (ADR-045, step 2): a member cut off reaches no
//! peer and no peer reaches it, while its clients still do; and what is
//! left of test processes that no longer run is found.

use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::TestResult;
use crate::client;
use crate::commands;
use crate::containers::{self, orphans};
use crate::group::{Group, Kind, MEMBERS};

/// How long the members have to elect a leader, and to answer reads.
const WAIT: Duration = Duration::from_secs(120);

/// A Flow no client creates, read to learn whether a member answers reads.
const PROBE: &str = "p0-probe";

#[test]
fn orphans_are_the_ids_of_processes_that_no_longer_run_and_only_those() {
    let listing = "c1 100\nc2 200\n\nc3 not-a-pid\nc4 300\nc5\n";
    assert_eq!(orphans(listing, |pid| pid == 200), ["c1", "c4"]);
    assert_eq!(orphans("", |_| false), Vec::<String>::new());
}

#[test]
#[ignore = "needs Docker, for scripts/histories-containers.sh"]
fn a_member_cut_off_reaches_no_peer_and_none_reaches_it_while_its_clients_still_do() -> TestResult {
    let root = root()?;
    let checked = cut_off(&root);
    if checked.is_ok() {
        std::fs::remove_dir_all(&root)?;
    }
    checked.map_err(|error| format!("{error}\nkept in {}", root.display()).into())
}

/// Starts a group in containers under `root`, cuts its leader off once
/// every member joined and joins it again, checking who reaches whom at each
/// step.
fn cut_off(root: &std::path::Path) -> TestResult {
    let kind = Kind::Containers(containers::node_binary()?);
    let mut group = Group::start(root, &kind, Duration::from_secs(600))?;
    joined(&mut group)?;
    let cut = group.await_leader(WAIT).ok_or("no member led")?;
    let others: Vec<usize> = (0..MEMBERS).filter(|&other| other != cut).collect();
    for &other in &others {
        if !group.reaches(cut, other)? || !group.reaches(other, cut)? {
            return Err(format!("m{} and m{} did not reach each other", cut + 1, other + 1).into());
        }
    }
    group.isolate(cut)?;
    for &other in &others {
        if group.reaches(cut, other)? || group.reaches(other, cut)? {
            return Err(format!(
                "m{} and m{} reached each other across the cut",
                cut + 1,
                other + 1
            )
            .into());
        }
    }
    let port = group.http_ports().get(cut).copied().ok_or("no port")?;
    if client::probe(port, "/health") != Some(200) {
        return Err(format!(
            "m{}'s clients did not reach it once it was cut off",
            cut + 1
        )
        .into());
    }
    within(WAIT, "another member to lead", || {
        Ok(others.iter().any(|&other| group.leads(other)))
    })?;
    group.rejoin(cut)?;
    for &other in &others {
        if !group.reaches(cut, other)? || !group.reaches(other, cut)? {
            return Err(format!(
                "m{} and m{} did not reach each other once joined",
                cut + 1,
                other + 1
            )
            .into());
        }
    }
    reads(&mut group, cut)
}

/// Waits until every member of a new group may vote. One that started
/// without data votes only once every other member told it what it holds
/// (ADR-019): with the leader cut off before that, none leads until it is
/// back. A member takes no entry before then, so it answers no read, and it
/// votes within a tenth of a second of the entry the read waited for.
fn joined(group: &mut Group) -> TestResult {
    for member in 0..MEMBERS {
        reads(group, member)?;
    }
    std::thread::sleep(Duration::from_millis(300));
    Ok(())
}

/// Waits until `member` answers a read; a member that a lost round stopped
/// meanwhile is started again.
fn reads(group: &mut Group, member: usize) -> TestResult {
    let port = group.http_ports().get(member).copied().ok_or("no port")?;
    within(WAIT, &format!("m{} to answer a read", member + 1), || {
        for (member, status) in group.restart_stopped()? {
            if status.code() != Some(crate::group::POISONED) {
                return Err(format!("m{member} stopped by itself: {status}").into());
            }
        }
        Ok(commands::read(port, PROBE).outcome.done().is_some())
    })
}

/// Waits up to `limit` for `done` to hold.
fn within(limit: Duration, what: &str, mut done: impl FnMut() -> TestResult<bool>) -> TestResult {
    let deadline = Instant::now().checked_add(limit).ok_or("no deadline")?;
    while Instant::now() < deadline {
        if done()? {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    Err(format!("waited {limit:?} for {what}").into())
}

/// A new directory for the test's group.
fn root() -> TestResult<PathBuf> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let path =
        std::env::temp_dir().join(format!("wf-histories-cut-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&path)?;
    Ok(path)
}
