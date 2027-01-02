//! The faults of a run (ADR-045), every half second to two and a half, each on
//! one member, on two together or on all three (step 5): a member killed
//! (`SIGKILL`) and started again within two and a half seconds; paused
//! (`SIGSTOP`) for up to five and resumed; or wiped: killed, its data directory
//! emptied, and started again within two and a half seconds.
//!
//! When members run in containers, one may also be cut off from its peers for
//! up to five seconds while its clients still reach it, and joined again; have
//! its wall clock shifted (step 4): set on the host's again, or ahead or behind
//! by seconds, minutes or one to two hours, until its next shift or the end of
//! the faults; or lose its power (step 10, `disks`): stopped as by a kill, but
//! without what it had written and not synced, and started again as after one.
//! A cut may also be partial (step 9, `cuts`): two members parted from each
//! other while the third reaches both, a member deafened, which its peers hear
//! but which hears neither, or one muted, which hears them but which neither
//! hears.
//!
//! Two members are killed, paused or cut off together, one right after the
//! other, never wiped, and all three are killed so, or lose their power all at
//! once, and are started again: a fault on one strikes the leader half the
//! time, and one on two strikes the leader and another half the time, both
//! followers the other half. A wiped member is faulty until it votes again, which it does
//! once it caught up (ADR-019, ADR-042), so the next fault waits until it
//! answers a read: two members that lost their data at once leave the group
//! without a leader for good, by design. A member that lost its power lost
//! nothing it promised, so no fault waits for it.
//!
//! Between faults, a member that stopped by itself is started again, as its
//! service manager would start it: a lost round stops a member with status 75,
//! and any other stop fails the run. A member may stop just before a fault
//! strikes it: a kill, a wipe or a power cut then notes its stop as its own,
//! and a pause passes over it, for the next check between faults to note.
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::process::ExitStatus;
use std::thread;
use std::time::{Duration, Instant};

use crate::TestResult;
use crate::clocks;
use crate::commands;
use crate::cuts;
use crate::draws::Draws;
use crate::group::{Group, MEMBERS, POISONED};
use crate::workload::Shared;

/// How long a wiped member has to answer a read before the run fails.
const CATCH_UP: Duration = Duration::from_secs(60);

/// A Flow no client creates, read to learn whether a member answers reads.
const PROBE: &str = "p0-probe";

/// A fault, as drawn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fault {
    /// A member killed and started again.
    Kill,
    /// A member paused and resumed.
    Pause,
    /// A member killed, its data directory emptied, and started again.
    Wipe,
    /// A member cut off from its peers and joined again.
    Cut,
    /// Two members that do not reach each other while the third reaches
    /// both, and do again.
    Part,
    /// A member that hears neither peer while both hear it, and does again.
    Deafen,
    /// A member that neither peer hears while it hears both, and do again.
    Mute,
    /// A member's wall clock shifted.
    Shift,
    /// Two members killed, one right after the other, and started again.
    KillTwo,
    /// Two members paused, one right after the other, and resumed.
    PauseTwo,
    /// Two members cut off, one right after the other, and joined again.
    CutTwo,
    /// Every member killed, one right after another, and started again.
    KillAll,
    /// A member whose power is cut, which loses what it had not synced, and
    /// started again.
    Power,
    /// Every member's power cut, all at once, and all started again.
    PowerAll,
}

use Fault::{
    Cut, CutTwo, Deafen, Kill, KillAll, KillTwo, Mute, Part, Pause, PauseTwo, Power, PowerAll,
    Shift, Wipe,
};

/// Every fault, in the order a run's summary counts them.
const ALL: [Fault; 14] = [
    Kill, Pause, Wipe, Cut, Part, Deafen, Mute, Shift, KillTwo, PauseTwo, CutTwo, KillAll, Power,
    PowerAll,
];

impl Fault {
    /// What a run's notes call it.
    const fn name(self) -> &'static str {
        match self {
            Kill => "killed",
            Pause => "paused",
            Wipe => "wiped",
            Cut => "cut off",
            Part => "two parted",
            Deafen => "deafened",
            Mute => "muted",
            Shift => "clock shifted",
            KillTwo => "two killed",
            PauseTwo => "two paused",
            CutTwo => "two cut off",
            KillAll => "all killed",
            Power => "lost power",
            PowerAll => "all lost power",
        }
    }

    /// Whether it strikes a majority: two members, or all three.
    pub(crate) const fn majority(self) -> bool {
        matches!(self, KillTwo | PauseTwo | CutTwo | KillAll | PowerAll)
    }

    /// Whether it strikes two members.
    const fn pair(self) -> bool {
        matches!(self, KillTwo | PauseTwo | CutTwo | Part)
    }
}

/// The faults a group draws from, each as often as it is listed: members in
/// containers can also be cut off, in full or in part, their clocks shifted
/// and their power cut.
pub(crate) fn table(contained: bool) -> &'static [Fault] {
    if contained {
        &[
            Kill, Kill, Pause, Pause, Wipe, Cut, Cut, Part, Part, Deafen, Mute, Shift, Shift,
            KillTwo, PauseTwo, CutTwo, KillAll, Power, Power, PowerAll, PowerAll,
        ]
    } else {
        &[Kill, Kill, Pause, Pause, Wipe, KillTwo, PauseTwo, KillAll]
    }
}

/// The members `fault` strikes, by index: the leader when `chase` and one
/// leads, else `other`; or, for a fault on two, all but one: the
/// leader and another (`other`, or the next member when that is the
/// leader) when `chase`, all but the leader otherwise, and all but `other`
/// while none leads; or, for a kill or a power cut of all, every member.
pub(crate) fn struck(fault: Fault, leader: Option<usize>, chase: bool, other: usize) -> Vec<usize> {
    if matches!(fault, KillAll | PowerAll) {
        return (0..MEMBERS).collect();
    }
    if !fault.pair() {
        return vec![if chase {
            leader.unwrap_or(other)
        } else {
            other
        }];
    }
    let spared = match leader {
        Some(leader) if chase => {
            let another = if other == leader {
                leader.saturating_add(1) % MEMBERS
            } else {
                other
            };
            (0..MEMBERS).find(|&member| member != leader && member != another)
        }
        Some(leader) => Some(leader),
        None => Some(other),
    };
    (0..MEMBERS)
        .filter(|&member| Some(member) != spared)
        .collect()
}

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
        for (count, fault) in ALL.into_iter().enumerate() {
            let name = fault.name();
            let struck = self.struck.get(name).copied().unwrap_or_default();
            let comma = if count == 0 { "" } else { ", " };
            let _written = write!(text, "{comma}{struck} {name}");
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
    let faults = table(group.contained());
    while shared.now() < until {
        thread::sleep(draws.millis(500, 2_500));
        notes.stopped(shared.now(), group.restart_stopped()?);
        let leader = group.leader();
        let chase = draws.below(2) == 0;
        let other = draws.index(MEMBERS);
        let fault = faults
            .get(draws.index(faults.len()))
            .copied()
            .unwrap_or(Kill);
        let hold = draws.millis(0, 5_000);
        // Drawn only for a shift, so other faults draw as without shifts.
        let offset = if fault == Shift {
            clocks::drawn(&mut draws)
        } else {
            0
        };
        let members = struck(fault, leader, chase, other);
        let at = shared.now();
        strike(group, &members, fault, (hold, offset))?;
        let to = if fault == Shift {
            format!(" to {offset:+} s")
        } else {
            String::new()
        };
        notes.events.push(format!(
            "{at:?}: {} {}{to}, back at {:?}",
            who(&members, leader),
            fault.name(),
            shared.now()
        ));
        let count = notes.struck.entry(fault.name()).or_default();
        *count = count.saturating_add(1);
        if let (Wipe, Some(&member)) = (fault, members.first()) {
            caught_up(group, member, shared, notes)?;
        }
    }
    Ok(())
}

/// `members`, each with its role: `m1 (leader) and m3 (follower)`.
fn who(members: &[usize], leader: Option<usize>) -> String {
    let named: Vec<String> = members
        .iter()
        .map(|&member| {
            let role = if leader == Some(member) {
                "leader"
            } else {
                "follower"
            };
            format!("m{} ({role})", member.saturating_add(1))
        })
        .collect();
    named.join(" and ")
}

/// Strikes `members` with `fault` for up to `hold`, or shifts a clock to
/// `offset` seconds from the host's. Members are struck one right after
/// another, a kill once the member before stopped, but lose their power all at
/// once; they come back one right after another once the hold is over.
fn strike(
    group: &mut Group,
    members: &[usize],
    fault: Fault,
    (hold, offset): (Duration, i64),
) -> TestResult {
    match fault {
        Kill | KillTwo | KillAll | Wipe | Power | PowerAll => {
            match fault {
                Power | PowerAll => group.power_off(members)?,
                Wipe => members.iter().try_for_each(|&member| group.wipe(member))?,
                _ => members.iter().try_for_each(|&member| group.kill(member))?,
            }
            thread::sleep(hold / 2);
            for &member in members {
                group.restart(member)?;
            }
        }
        Pause | PauseTwo => {
            for &member in members {
                group.pause(member)?;
            }
            thread::sleep(hold);
            for &member in members {
                group.resume(member)?;
            }
        }
        Cut | CutTwo => {
            for &member in members {
                group.isolate(member)?;
            }
            thread::sleep(hold);
            for &member in members {
                group.rejoin(member)?;
            }
        }
        Part | Deafen | Mute => {
            if let Some(dropped) = cuts::dropped(fault, members) {
                group.drop_traffic(&dropped)?;
                thread::sleep(hold);
                group.pass_traffic(dropped.at)?;
            }
        }
        Shift => {
            for &member in members {
                group.shift(member, offset)?;
            }
        }
    }
    Ok(())
}

/// Waits up to `limit` until every member answers a read, and so votes, for the
/// reason [`caught_up`] gives. The group leads as soon as two of its members
/// have found it new. The third, slow to ask the others, is as faulty as a
/// wiped one until it did: a wipe of another one then left no leader for good.
pub(crate) fn all_vote(group: &Group, limit: Duration) -> TestResult {
    let deadline = Instant::now().checked_add(limit).ok_or("no deadline")?;
    for (index, port) in group.http_ports().into_iter().enumerate() {
        while commands::read(port, PROBE).outcome.done().is_none() {
            if Instant::now() > deadline {
                let id = index.saturating_add(1);
                return Err(format!("m{id} answered no read within {limit:?} of its start").into());
            }
            thread::sleep(Duration::from_millis(100));
        }
    }
    thread::sleep(Duration::from_millis(300));
    Ok(())
}

/// Waits until the wiped `member` answers a read. A read on any member waits
/// until the member applied what the leader had committed when the read
/// came (ADR-018), so the member then applied a commit point the leader set
/// in its own term, and votes again (ADR-042); its ballot looks again every
/// tenth of a second.
pub(crate) fn caught_up(
    group: &mut Group,
    member: usize,
    shared: &Shared,
    notes: &mut Notes,
) -> TestResult {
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
