//! The members' disks in containers (ADR-045, step 10): a power cut loses
//! what was written and not synced, and nothing synced; a kill loses
//! neither; and the member serves again after each.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::TestResult;
use crate::commands;
use crate::containers;
use crate::group::{Group, Kind, MEMBERS};
use crate::history::Seen;

/// How long the members have to elect a leader, and to answer reads.
const WAIT: Duration = Duration::from_secs(60);

/// Writes `NAME` and syncs it, then `NAME-late` and does not.
const WRITE: &str = "cd /data && echo x > NAME && sync NAME && echo x > NAME-late";

#[test]
#[ignore = "needs Docker, for scripts/histories-containers.sh"]
fn a_member_in_containers_that_loses_its_power_keeps_what_it_synced_and_no_more() -> TestResult {
    let root = root()?;
    let checked = power_cut(&root);
    if checked.is_ok() {
        std::fs::remove_dir_all(&root)?;
    }
    checked.map_err(|error| format!("{error}\nkept in {}", root.display()).into())
}

/// Starts a group in containers under `root`; kills one member, cuts its
/// power and wipes it, and looks at its files after each. Then cuts the
/// power of all three: a Flow whose create was done is there after. Last,
/// keeps what they stored, as a failed run does.
fn power_cut(root: &Path) -> TestResult {
    let kind = Kind::Containers(containers::node_binary()?);
    let mut group = Group::start(root, &kind, Duration::from_secs(600))?;
    serves(&mut group, "at first")?;

    group.shell(0, &WRITE.replace("NAME", "killed"))?;
    group.kill(0)?;
    group.restart(0)?;
    serves(&mut group, "after a kill")?;
    holds(&group, "killed", &["killed", "killed-late"])?;

    group.shell(0, &WRITE.replace("NAME", "cut"))?;
    group.power_off(&[0])?;
    group.restart(0)?;
    serves(&mut group, "after a power cut")?;
    holds(&group, "cut", &["cut"])?;

    group.wipe(0)?;
    group.restart(0)?;
    serves(&mut group, "after a wipe")?;
    holds(&group, "killed", &[])?;

    let leader = group.await_leader(WAIT).ok_or("no member led")?;
    let port = group.http_ports().get(leader).copied().ok_or("no port")?;
    let created = commands::create(port, "p1-power").outcome;
    if created.done().is_none() {
        return Err(format!("the create was not done: {created:?}").into());
    }
    group.power_off(&[0, 1, 2])?;
    for index in 0..MEMBERS {
        group.restart(index)?;
    }
    serves(&mut group, "after all lost power")?;
    let port = group.http_ports().first().copied().ok_or("no port")?;
    let read = commands::read(port, "p1-power").outcome;
    if !matches!(read.done(), Some(Seen::Present { .. })) {
        return Err(format!("after all lost power the Flow reads {read:?}").into());
    }

    group.keep()?;
    let (dir, _) = group.files(0)?;
    if std::fs::metadata(dir.join("disk.tar.gz"))?.len() == 0 {
        return Err("m1's disk was kept empty".into());
    }
    Ok(())
}

/// Waits until the first member answers a read, in a group none of whose
/// members stops by itself meanwhile, but by a lost round.
fn serves(group: &mut Group, when: &str) -> TestResult {
    let port = group.http_ports().first().copied().ok_or("no port")?;
    let deadline = Instant::now().checked_add(WAIT).ok_or("no deadline")?;
    while Instant::now() < deadline {
        for (member, status) in group.restart_stopped()? {
            if status.code() != Some(crate::group::POISONED) {
                return Err(format!("{when}, m{member} stopped by itself: {status}").into());
            }
        }
        if commands::read(port, "p0-probe").outcome.done().is_some() {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(format!("{when}, m1 answered no read within {WAIT:?}").into())
}

/// Checks that of the files whose names begin with `prefix` the first
/// member holds `expected`, those with something in them: the node's own
/// sync may have kept the name of a file whose bytes were never synced.
fn holds(group: &Group, prefix: &str, expected: &[&str]) -> TestResult {
    let find = format!("find /data -maxdepth 1 -name '{prefix}*' -size +0 -printf '%f\\n' | sort");
    let found = group.shell(0, &find)?;
    let held: Vec<&str> = found.lines().collect();
    if held == expected {
        return Ok(());
    }
    Err(format!("of {prefix}'s files m1 holds {held:?}, not {expected:?}").into())
}

/// A new directory for the test's group.
fn root() -> TestResult<PathBuf> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let path =
        std::env::temp_dir().join(format!("wf-histories-power-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&path)?;
    Ok(path)
}
