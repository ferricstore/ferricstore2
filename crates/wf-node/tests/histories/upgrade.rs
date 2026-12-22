//! A rolling upgrade under load (ADR-047), in place of a run's faults: the
//! members of a group that the last release formed are replaced one at a
//! time by this one, one of them goes back and is replaced again, and an old
//! member takes a snapshot from a new leader. The group then raises its
//! format level, a member stopped at once and an emptied one keep up at that
//! level, and the last release refuses the group's data and leaves it as it
//! was. The run's checker holds every operation meanwhile to its model.

use std::fs;
use std::path::Path;
use std::process::ExitStatus;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::TestResult;
use crate::client;
use crate::faults::{Notes, caught_up};
use crate::group::{Group, MEMBERS};
use crate::history::Outcome;
use crate::workload::Shared;

/// The newest format level the last release reads, and this one.
const OLD: i64 = 1;
const NEW: i64 = 2;

/// How long the clients run between two steps.
const WORK: Duration = Duration::from_secs(3);

/// How long a member may take to stop, and the group to answer as it must.
const LIMIT: Duration = Duration::from_secs(60);

/// Sends the container's node `SIGTERM`, as a service manager stops it.
const TERMINATE: &str = "for name in /proc/[0-9]*/comm; do \
    if [ \"$(cat \"$name\" 2>/dev/null)\" = ferricstore2 ]; then \
    kill -TERM \"$(basename \"$(dirname \"$name\")\")\"; fi; done";

/// The two releases' node binaries.
pub(crate) struct Releases<'r> {
    pub(crate) old: &'r Path,
    pub(crate) new: &'r Path,
}

/// The group being upgraded, on the run's clock.
struct Rolling<'r> {
    group: &'r mut Group,
    shared: &'r Shared,
    notes: &'r mut Notes,
}

/// Tries `check` until it answers or [`LIMIT`] passes; its last word then.
fn until<T>(mut check: impl FnMut() -> Result<T, String>) -> TestResult<T> {
    let deadline = Instant::now().checked_add(LIMIT).ok_or("no deadline")?;
    loop {
        match check() {
            Ok(found) => return Ok(found),
            Err(why) if Instant::now() > deadline => return Err(why.into()),
            Err(_) => thread::sleep(Duration::from_millis(200)),
        }
    }
}

impl Rolling<'_> {
    fn note(&mut self, step: &str) {
        let event = format!("{:?}: {step}", self.shared.now());
        println!("  {event}");
        self.notes.events.push(event);
    }

    /// Waits until member `index` stopped by itself: its status.
    fn stops(&mut self, index: usize) -> TestResult<ExitStatus> {
        let group = &mut *self.group;
        until(|| match group.exited(index) {
            Ok(Some(status)) => Ok(status),
            Ok(None) => Err(format!("m{} still runs", index.saturating_add(1))),
            Err(error) => Err(error.to_string()),
        })
    }

    /// Stops member `index` as an operator does, and has it run `binary`
    /// from its next start on.
    fn install(&mut self, index: usize, binary: &Path) -> TestResult {
        self.group.shell(index, TERMINATE)?;
        let status = self.stops(index)?;
        if !status.success() {
            return Err(format!("m{} stopped with {status}", index.saturating_add(1)).into());
        }
        self.group.install(index, binary)
    }

    /// Starts member `index` and waits until it answers current reads.
    fn starts(&mut self, index: usize, step: &str) -> TestResult {
        self.group.restart(index)?;
        caught_up(self.group, index, self.shared, self.notes)?;
        self.note(&format!("m{} {step}", index.saturating_add(1)));
        thread::sleep(WORK);
        Ok(())
    }

    /// `CLUSTER.UPGRADE <sub>`'s answer from member `index`.
    fn ask(&self, index: usize, sub: &str) -> Result<Value, String> {
        let port = self.group.http_ports().get(index).copied();
        let command = ["CLUSTER.UPGRADE".to_owned(), sub.to_owned()];
        match client::send(port.ok_or("no such member")?, &command) {
            Outcome::Done(value) => Ok(value),
            Outcome::Refused(why) | Outcome::Unknown(why) => Err(why),
        }
    }

    /// Waits until each of `asked`, members of this release, says that the
    /// group writes level `active` and that its members read up to `newest`:
    /// it can be raised to the newest once every member reads it.
    fn levels(&self, asked: &[usize], active: i64, newest: [i64; MEMBERS]) -> TestResult {
        let [one, two, three] = newest;
        let members = serde_json::json!({
            "ferricstore2-1": one, "ferricstore2-2": two, "ferricstore2-3": three,
        });
        let next = if newest == [one; MEMBERS] {
            Value::from(one.max(active))
        } else {
            Value::Null
        };
        let told = |status: &Value| {
            status.get("active") == Some(&active.into())
                && status.get("next") == Some(&next)
                && status.get("members") == Some(&members)
        };
        let wanted = format!("level {active}, next {next} of {members}");
        for &index in asked {
            until(|| match self.ask(index, "STATUS")? {
                status if told(&status) => Ok(()),
                status => Err(format!("{wanted}, not {status}")),
            })?;
        }
        Ok(())
    }

    /// Has the group's leader raise the level: the level it answers.
    fn finalize(&self) -> TestResult<Value> {
        until(|| {
            let leader = self.group.leader().ok_or("no member leads")?;
            self.ask(leader, "FINALIZE")
        })
    }

    /// `FINALIZE` with members of the last release left: the leader, of this
    /// one, refuses and names them, `older`.
    fn refuses(&self, older: &str) -> TestResult {
        let leader = self.group.leader().ok_or("no member leads")?;
        match self.ask(leader, "FINALIZE") {
            Err(why) if why.contains(older) => Ok(()),
            answer => Err(format!("{older} is older, and FINALIZE answered {answer:?}").into()),
        }
    }

    /// Has member `index` start the last release on a raised group's data:
    /// it must stop by itself, as failed, and leave the data to this one.
    fn goes_back(&mut self, index: usize, releases: &Releases<'_>) -> TestResult {
        self.install(index, releases.old)?;
        self.group.restart(index)?;
        let status = self.stops(index)?;
        let (_, log) = self.group.files(index)?;
        let log = fs::read_to_string(log)?;
        let why = log.lines().last().unwrap_or_default().to_owned();
        if status.code() != Some(1) {
            return Err(format!("the last release ended with {status}: {why}").into());
        }
        self.note(&format!("the last release stopped, {status}: {why}"));
        self.group.install(index, releases.new)?;
        self.starts(index, "runs this release again")?;
        self.levels(&[0, 1, 2], NEW, [NEW; MEMBERS])
    }
}

/// Upgrades `group` from the last release, which formed it, to this one.
pub(crate) fn roll(
    group: &mut Group,
    shared: &Shared,
    releases: &Releases<'_>,
    notes: &mut Notes,
) -> TestResult {
    let mut rolling = Rolling {
        group,
        shared,
        notes,
    };
    thread::sleep(WORK);
    rolling.install(0, releases.new)?;
    rolling.starts(0, "runs this release")?;
    rolling.levels(&[0], OLD, [NEW, OLD, OLD])?;
    rolling.install(0, releases.old)?;
    rolling.starts(0, "is back on the last release")?;
    for index in [0, 1] {
        rolling.install(index, releases.new)?;
        rolling.starts(index, "runs this release")?;
    }
    rolling.levels(&[0, 1], OLD, [NEW, NEW, OLD])?;
    // The leader is then of this release, and so is the snapshot it sends.
    rolling.group.wipe(2)?;
    rolling.starts(2, "was emptied and is back, on the last release")?;
    if rolling.group.leads(2) {
        return Err("an emptied member leads".into());
    }
    rolling.refuses("ferricstore2-3")?;
    rolling.install(2, releases.new)?;
    rolling.starts(2, "runs this release")?;
    rolling.levels(&[0, 1, 2], OLD, [NEW; MEMBERS])?;

    let raised = rolling.finalize()?;
    if raised != NEW {
        return Err(format!("raised to {raised}").into());
    }
    rolling.note("the group is raised");
    // At once, the level may still be in the member's log only; later, its
    // snapshot carries it.
    rolling.goes_back(2, releases)?;
    rolling.group.kill(0)?;
    rolling.starts(0, "was killed and is back")?;
    rolling.group.wipe(1)?;
    rolling.starts(1, "was emptied and is back")?;
    rolling.levels(&[0, 1, 2], NEW, [NEW; MEMBERS])?;
    rolling.goes_back(2, releases)
}
