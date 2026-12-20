//! The faults of a run (ADR-045), one member at a time, every half second
//! to two and a half: killed (`SIGKILL`) and started again within two and
//! a half seconds; paused (`SIGSTOP`) for up to five and resumed; wiped:
//! killed, its data directory emptied, and started again within two and a
//! half seconds; or, when its members run in containers, cut off from its
//! peers for up to five seconds while its clients still reach it, and
//! joined again; or, in containers too, its wall clock shifted (step 4):
//! set on the host's again, or ahead or behind by seconds, minutes or one to
//! two hours, until its next shift or the end of the faults. Half the time
//! the member is the one that says it leads.
//! A wiped member is faulty until it votes again, which it does once it
//! caught up (ADR-019, ADR-042), so the next fault waits until it answers a
//! read: two members that lost their data at once leave the group without
//! a leader for good, by design. Between faults, a member that stopped by
//! itself is started again, as its service manager would start it: a lost
//! round stops a member with status 75, and any other stop fails the run.
//! A member may stop just before a fault strikes it: a kill or a wipe then
//! notes its stop as its own, and a pause passes over it, for the next
//! check between faults to note.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::process::ExitStatus;
use std::thread;
use std::time::{Duration, Instant};

use crate::TestResult;
use crate::clocks;
use crate::commands;
use crate::draws::Draws;
use crate::group::{Group, MEMBERS, POISONED};
use crate::workload::Shared;

/// How long a wiped member has to answer a read before the run fails.
const CATCH_UP: Duration = Duration::from_secs(60);

/// A Flow no client creates, read to learn whether a member answers reads.
const PROBE: &str = "p0-probe";

/// What each fault is called in the run's notes.
const KILLED: &str = "killed";
const PAUSED: &str = "paused";
const WIPED: &str = "wiped";
const CUT: &str = "cut off";
const SHIFTED: &str = "clock shifted";

/// What the faults did, and what members did by themselves.
#[derive(Default)]
pub(crate) struct Notes {
    /// Each fault and each stop, with its time on the run's clock.
    pub(crate) events: Vec<String>,
    /// Faults, by what they did.
    pub(crate) struck: BTreeMap<&'static str, usize>,
    /// Members a lost round stopped.
    pub(crate) poisoned: usize,
    /// Members that stopped otherwise, and wiped members that did not
    /// catch up.
    pub(crate) failed: Vec<String>,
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

    /// The faults, for the run's summary.
    pub(crate) fn faults(&self) -> String {
        let all: usize = self.struck.values().sum();
        let mut text = format!("{all} faults (");
        for (count, fault) in [KILLED, PAUSED, WIPED, CUT, SHIFTED]
            .into_iter()
            .enumerate()
        {
            let struck = self.struck.get(fault).copied().unwrap_or_default();
            let comma = if count == 0 { "" } else { ", " };
            let _written = write!(text, "{comma}{struck} {fault}");
        }
        let _written = write!(
            text,
            "; each wiped member answered reads within {:?})",
            self.slowest_catch_up
        );
        text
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
    // Without partitions and clocks the faults are drawn as before them.
    let kinds = match (group.partitions(), group.clocks()) {
        (_, true) => 10,
        (true, false) => 8,
        (false, false) => 5,
    };
    while shared.now() < until {
        thread::sleep(draws.millis(500, 2_500));
        notes.stopped(shared.now(), group.restart_stopped()?);
        let leader = group.leader();
        let chase = draws.below(2) == 0;
        let other = draws.index(MEMBERS);
        let kind = draws.below(kinds);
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
        // Drawn only for a shift, so faults without one draw as before.
        let offset = if kind >= SHIFTS {
            clocks::drawn(&mut draws)
        } else {
            0
        };
        let at = shared.now();
        let fault = strike(group, member, kind, (hold, offset))?;
        let id = member.saturating_add(1);
        let to = if fault == SHIFTED {
            format!(" to {offset:+} s")
        } else {
            String::new()
        };
        notes.events.push(format!(
            "{at:?}: m{id} ({role}) {fault}{to}, back at {:?}",
            shared.now()
        ));
        let struck = notes.struck.entry(fault).or_default();
        *struck = struck.saturating_add(1);
        if fault == WIPED {
            caught_up(group, member, shared, notes)?;
        }
    }
    Ok(())
}

/// The first fault kind that shifts a member's clock.
const SHIFTS: u64 = 8;

/// Strikes `member` with fault `kind` for up to `hold`, or shifts its clock
/// to `offset` seconds from the host's: what it did.
fn strike(
    group: &mut Group,
    member: usize,
    kind: u64,
    (hold, offset): (Duration, i64),
) -> TestResult<&'static str> {
    match kind {
        0 | 1 => {
            group.kill(member)?;
            thread::sleep(hold / 2);
            group.restart(member)?;
            Ok(KILLED)
        }
        2 | 3 => {
            group.pause(member)?;
            thread::sleep(hold);
            group.resume(member)?;
            Ok(PAUSED)
        }
        4 => {
            group.wipe(member)?;
            thread::sleep(hold / 2);
            group.restart(member)?;
            Ok(WIPED)
        }
        5..SHIFTS => {
            group.isolate(member)?;
            thread::sleep(hold);
            group.rejoin(member)?;
            Ok(CUT)
        }
        _ => {
            group.shift(member, offset)?;
            Ok(SHIFTED)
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
