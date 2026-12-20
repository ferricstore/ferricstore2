//! The faults of a run (ADR-045), one member at a time, every half second
//! to two and a half: killed (`SIGKILL`) and started again within two and
//! a half seconds; paused (`SIGSTOP`) for up to five and resumed; or wiped:
//! killed, its data directory emptied, and started again within two and a
//! half seconds. Half the time the member is the one that says it leads.
//! A wiped member is faulty until it votes again, which it does once it
//! caught up (ADR-019, ADR-042), so the next fault waits until it answers a
//! read: two members that lost their data at once leave the group without
//! a leader for good, by design. Between faults, a member that stopped by
//! itself is started again, as its service manager would start it: a lost
//! round stops a member with status 75, and any other stop fails the run.

use std::process::ExitStatus;
use std::thread;
use std::time::{Duration, Instant};

use crate::TestResult;
use crate::commands;
use crate::draws::Draws;
use crate::group::{Group, MEMBERS, POISONED};
use crate::workload::Shared;

/// How long a wiped member has to answer a read before the run fails.
const CATCH_UP: Duration = Duration::from_secs(60);

/// A Flow no client creates, read to learn whether a member answers reads.
const PROBE: &str = "p0-probe";

/// What a wipe is called in the run's notes.
const WIPED: &str = "wiped";

/// What the faults did, and what members did by themselves.
#[derive(Default)]
pub(crate) struct Notes {
    /// Each fault and each stop, with its time on the run's clock.
    pub(crate) events: Vec<String>,
    pub(crate) faults: usize,
    /// Members a lost round stopped.
    pub(crate) poisoned: usize,
    /// Members that stopped otherwise, and wiped members that did not
    /// catch up.
    pub(crate) failed: Vec<String>,
    /// Members wiped.
    pub(crate) wipes: usize,
    /// The longest a wiped member took to answer a read once started again.
    pub(crate) slowest_catch_up: Duration,
}

impl Notes {
    /// Notes members that stopped by themselves, found at `at`.
    pub(crate) fn stopped(&mut self, at: Duration, stopped: Vec<(usize, ExitStatus)>) {
        for (member, status) in stopped {
            let event = format!("{at:?}: m{member} stopped by itself: {status}");
            if status.code() == Some(POISONED) {
                self.poisoned = self.poisoned.saturating_add(1);
            } else {
                self.failed.push(event.clone());
            }
            self.events.push(event);
        }
    }
}

/// Injects faults until `until` on the run's clock.
pub(crate) fn inject(
    group: &mut Group,
    shared: &Shared,
    seed: u64,
    until: Duration,
    notes: &mut Notes,
) -> TestResult {
    let mut draws = Draws::new(seed);
    while shared.now() < until {
        thread::sleep(draws.millis(500, 2_500));
        notes.stopped(shared.now(), group.restart_stopped()?);
        let leader = group.leader();
        let chase = draws.below(2) == 0;
        let other = draws.index(MEMBERS);
        let kind = draws.below(5);
        let hold = draws.millis(0, 5_000);
        let member = if chase {
            leader.unwrap_or(other)
        } else {
            other
        };
        let role = if leader == Some(member) {
            "leader"
        } else {
            "follower"
        };
        let at = shared.now();
        let fault = strike(group, member, kind, hold)?;
        let id = member.saturating_add(1);
        notes.events.push(format!(
            "{at:?}: m{id} ({role}) {fault}, back at {:?}",
            shared.now()
        ));
        notes.faults = notes.faults.saturating_add(1);
        if fault == WIPED {
            notes.wipes = notes.wipes.saturating_add(1);
            caught_up(group, member, shared, notes)?;
        }
    }
    Ok(())
}

/// Strikes `member` with fault `kind` for up to `hold`: what it did.
fn strike(group: &mut Group, member: usize, kind: u64, hold: Duration) -> TestResult<&'static str> {
    match kind {
        0 | 1 => {
            group.kill(member)?;
            thread::sleep(hold / 2);
            group.restart(member)?;
            Ok("killed")
        }
        2 | 3 => {
            group.pause(member)?;
            thread::sleep(hold);
            group.resume(member)?;
            Ok("paused")
        }
        _ => {
            group.wipe(member)?;
            thread::sleep(hold / 2);
            group.restart(member)?;
            Ok(WIPED)
        }
    }
}

/// Waits until the wiped `member` answers a read. A read on any member waits
/// until the member applied what the leader had committed when the read
/// came (ADR-018), so the member then applied a commit point the leader set
/// in its own term, and votes again (ADR-042); its ballot looks again every
/// tenth of a second.
fn caught_up(group: &mut Group, member: usize, shared: &Shared, notes: &mut Notes) -> TestResult {
    let port = group.http_ports().get(member).copied().unwrap_or_default();
    let id = member.saturating_add(1);
    let started = Instant::now();
    let deadline = started.checked_add(CATCH_UP).ok_or("no deadline")?;
    while Instant::now() < deadline {
        notes.stopped(shared.now(), group.restart_stopped()?);
        if commands::read(port, PROBE).outcome.done().is_some() {
            notes.slowest_catch_up = notes.slowest_catch_up.max(started.elapsed());
            thread::sleep(Duration::from_millis(300));
            notes
                .events
                .push(format!("{:?}: m{id} answers reads", shared.now()));
            return Ok(());
        }
        thread::sleep(Duration::from_millis(100));
    }
    notes.failed.push(format!(
        "{:?}: m{id} answered no read within {CATCH_UP:?} of its wipe",
        shared.now()
    ));
    Ok(())
}
