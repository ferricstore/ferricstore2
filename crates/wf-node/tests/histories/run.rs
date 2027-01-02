//! One run (ADR-045): a group, its clients and its faults for a while; then
//! every member healed, every Flow read on every member, and the history
//! checked. A run fails on a broken rule, on a done answer the model cannot
//! read, on a member that stopped other than by a lost round, on fewer
//! than ten completes done or no fail, retry, transition or cancel done,
//! and on last reads unanswered within two minutes. A failed run keeps its directory, as every run does with
//! `WF_HISTORY_KEEP` set: each member's log and `history.txt`, one
//! operation a line.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::Value;

use crate::TestResult;
use crate::checker::{self, Broken};
use crate::client;
use crate::commands;
use crate::faults::{self, Notes};
use crate::group::{Group, Kind};
use crate::history::{Act, History, Op, Outcome, Seen};
use crate::upgrade::{self, Releases};
use crate::workload::{self, READERS, Shared, WORKERS};

/// How long a run waits for a leader, at its start and after its faults.
const LEADER: Duration = Duration::from_secs(120);

/// How long a new group may take to raise its format level, and with it to
/// take a type's limit of releases.
const RAISED: Duration = Duration::from_secs(60);

/// How long the last reads may take.
const LAST_READS: Duration = Duration::from_secs(120);

/// Last reads in one request.
const BATCH: usize = 500;

/// The completes done a run needs: fewer, and its faults left too little
/// working for its history to tell much.
const FLOOR: usize = 10;

/// The changes besides completes a run needs one of done each: with none,
/// its history checked nothing of that command. A claim of two partitions
/// too, for the claims that ask two shards.
const EACH: [&str; 6] = [
    "fail",
    "retry",
    "release",
    "transition",
    "cancel",
    "pair claim",
];

/// How long a container's node may outlive its run's faults: more than the
/// waits for a leader and the last reads take.
const SPARE: Duration = Duration::from_secs(600);

/// A run's seed, how long its faults last, and where its members run.
pub(crate) struct Plan {
    pub(crate) seed: u64,
    pub(crate) faults_for: Duration,
    pub(crate) kind: Kind,
}

impl Plan {
    /// Whether every release of the run is past its type's limit, a retry:
    /// for odd seeds, so that runs one after another do both. A group that
    /// is upgraded takes no limit before its level is raised.
    fn past_limit(&self) -> bool {
        self.seed % 2 == 1 && !matches!(self.kind, Kind::Upgraded { .. })
    }
}

/// Runs `plan`: its summary, or why it failed and where its directory is.
/// With `WF_HISTORY_KEEP` set, a run that passed keeps its directory too.
pub(crate) fn run(plan: &Plan) -> TestResult<String> {
    let root = root(plan.seed)?;
    match attempt(plan, &root) {
        Ok(summary) if keep() => Ok(format!("{summary}\nkept in {}", root.display())),
        Ok(summary) => {
            std::fs::remove_dir_all(&root)?;
            Ok(summary)
        }
        Err(error) => Err(format!("{error}\nkept in {}", root.display()).into()),
    }
}

/// Whether a run that passed keeps its directory and history file.
fn keep() -> bool {
    std::env::var_os("WF_HISTORY_KEEP").is_some()
}

/// A new directory for a run.
fn root(seed: u64) -> TestResult<PathBuf> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let path = std::env::temp_dir().join(format!(
        "wf-histories-{}-{seed}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&path)?;
    Ok(path)
}

/// A client's seed, drawn from the run's.
fn mix(seed: u64, client: usize) -> u64 {
    let client = u64::try_from(client).unwrap_or_default().wrapping_add(1);
    seed ^ client.wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

/// The run; its group stops when this returns. A run that failed leaves
/// what its members stored under `root`.
fn attempt(plan: &Plan, root: &Path) -> TestResult<String> {
    let lifetime = plan.faults_for.saturating_add(SPARE);
    let mut group = Group::start(root, &plan.kind, lifetime)?;
    checked(plan, root, &mut group).map_err(|error| match group.keep() {
        Ok(()) => error,
        Err(lost) => format!("{error}\nthe members' data is lost: {lost}").into(),
    })
}

/// The run's faults, its last reads and what the checker says of both.
fn checked(plan: &Plan, root: &Path, group: &mut Group) -> TestResult<String> {
    group.await_leader(LEADER).ok_or("no member led")?;
    faults::all_vote(group, LEADER)?;
    if plan.past_limit() {
        no_releases(group)?;
    }
    let shared = Shared::new(group.http_ports());
    let mut notes = Notes::default();
    let injected = clients_and_faults(plan, group, &shared, &mut notes);
    notes.stopped(shared.now(), group.heal()?);
    injected?;
    let led = group.await_leader(LEADER).is_some();
    // Commands a resumed member held may run now; the last reads follow them.
    thread::sleep(Duration::from_secs(1));
    let ended = shared.now();
    let done = shared.done();
    let mut last = if led {
        last_reads(group, &mut notes, &shared, &done.flows)?
    } else {
        Last {
            unanswered: vec![format!(
                "no member led within {LEADER:?} of the faults' end"
            )],
            ..Last::default()
        }
    };
    last.strange.extend(done.strange);
    let history = History {
        ops: done.ops,
        last: last.reads,
    };
    let broken = checker::check(&history);
    let report = Report {
        plan,
        history: &history,
        notes: &notes,
        broken: &broken,
        strange: &last.strange,
        unanswered: &last.unanswered,
        ended,
    };
    let summary = report.summary();
    let failures = report.failures();
    if failures.is_empty() && !keep() {
        return Ok(summary);
    }
    std::fs::write(root.join("history.txt"), report.text())?;
    if failures.is_empty() {
        return Ok(summary);
    }
    Err(format!("{summary}\n{}", failures.join("\n")).into())
}

/// Has the group's type allow no release, once the group's format level is
/// raised.
fn no_releases(group: &Group) -> TestResult {
    let deadline = Instant::now().checked_add(RAISED).ok_or("no deadline")?;
    loop {
        let port = group
            .leader()
            .and_then(|leader| group.http_ports().get(leader).copied());
        let why = match port.map(commands::no_releases) {
            Some(Outcome::Done(_)) => return Ok(()),
            Some(Outcome::Refused(why) | Outcome::Unknown(why)) => why,
            None => "no member leads".to_owned(),
        };
        if Instant::now() > deadline {
            return Err(format!("the limit of releases was not set: {why}").into());
        }
        thread::sleep(Duration::from_millis(200));
    }
}

/// Runs the clients while the faults last, then stops them.
fn clients_and_faults(
    plan: &Plan,
    group: &mut Group,
    shared: &Shared,
    notes: &mut Notes,
) -> TestResult {
    let seed = plan.seed;
    thread::scope(|scope| {
        for client in 0..WORKERS.saturating_add(READERS) {
            let client_seed = mix(seed, client);
            if client < WORKERS {
                scope.spawn(move || workload::work(shared, client, client_seed));
            } else {
                scope.spawn(move || workload::read(shared, client, client_seed));
            }
        }
        let injected = match &plan.kind {
            Kind::Upgraded { old, new } => {
                upgrade::roll(group, shared, &Releases { old, new }, notes)
            }
            Kind::Processes | Kind::Containers(_) => {
                faults::inject(group, shared, seed, plan.faults_for, notes)
            }
        };
        shared.stop();
        injected
    })
}

/// What the last reads found.
#[derive(Default)]
struct Last {
    /// By member: each Flow as the member read it.
    reads: Vec<BTreeMap<String, Seen>>,
    /// Done answers the model could not read.
    strange: Vec<String>,
    /// Members that did not answer in time.
    unanswered: Vec<String>,
}

/// Every member's read of every Flow. A member that stops meanwhile, as a
/// resumed member that lost its round does, is started again.
fn last_reads(
    group: &mut Group,
    notes: &mut Notes,
    shared: &Shared,
    flows: &[String],
) -> TestResult<Last> {
    let deadline = Instant::now()
        .checked_add(LAST_READS)
        .ok_or("no deadline")?;
    let mut last = Last::default();
    for (index, port) in group.http_ports().into_iter().enumerate() {
        let member = index.saturating_add(1);
        let mut reads = BTreeMap::new();
        for chunk in flows.chunks(BATCH) {
            let gets: Vec<Vec<String>> = chunk.iter().map(|flow| commands::get(flow)).collect();
            let Some(values) = answered(group, notes, shared, port, &gets, deadline)? else {
                last.unanswered.push(format!(
                    "m{member} did not answer its last reads within {LAST_READS:?}"
                ));
                break;
            };
            take(member, chunk, values, &mut reads, &mut last.strange);
        }
        last.reads.push(reads);
    }
    Ok(last)
}

/// Takes member `member`'s reads of `chunk` into `reads`, and the values
/// the model cannot read into `strange`.
fn take(
    member: usize,
    chunk: &[String],
    values: Vec<Value>,
    reads: &mut BTreeMap<String, Seen>,
    strange: &mut Vec<String>,
) {
    for (flow, value) in chunk.iter().zip(values) {
        match commands::seen(&value) {
            Some(seen) => {
                reads.insert(flow.clone(), seen);
            }
            None => strange.push(format!("m{member}'s last read of {flow}: {value}")),
        }
    }
}

/// The values of a batch of reads, sent again until every read in it is
/// done or `deadline` passes; a member that stopped meanwhile is started
/// again.
fn answered(
    group: &mut Group,
    notes: &mut Notes,
    shared: &Shared,
    port: u16,
    gets: &[Vec<String>],
    deadline: Instant,
) -> TestResult<Option<Vec<Value>>> {
    while Instant::now() < deadline {
        if let Ok(outcomes) = client::batch(port, gets, client::WAIT) {
            let values: Option<Vec<Value>> = outcomes
                .into_iter()
                .map(|outcome| match outcome {
                    Outcome::Done(value) => Some(value),
                    Outcome::Refused(_) | Outcome::Unknown(_) => None,
                })
                .collect();
            if let Some(values) = values.filter(|values| values.len() == gets.len()) {
                return Ok(Some(values));
            }
        }
        notes.stopped(shared.now(), group.restart_stopped()?);
        thread::sleep(Duration::from_millis(200));
    }
    Ok(None)
}

/// What a run did, for its summary, its failures and its history file.
struct Report<'r> {
    plan: &'r Plan,
    history: &'r History,
    notes: &'r Notes,
    broken: &'r [Broken],
    strange: &'r [String],
    unanswered: &'r [String],
    /// When the clients' last operation could have ended.
    ended: Duration,
}

/// An operation's kind, its outcome's class, and why it was not done.
fn kind(act: &Act) -> (&'static str, &'static str, Option<&str>) {
    fn class<T>(outcome: &Outcome<T>) -> (&'static str, Option<&str>) {
        match outcome {
            Outcome::Done(_) => ("done", None),
            Outcome::Refused(why) => ("refused", Some(why)),
            Outcome::Unknown(why) => ("unknown", Some(why)),
        }
    }
    let (name, (class, why)) = match act {
        Act::Create { outcome, .. } => ("create", class(outcome)),
        Act::Claim {
            partitions,
            outcome,
        } if partitions.len() > 1 => ("pair claim", class(outcome)),
        Act::Claim { outcome, .. } => ("claim", class(outcome)),
        Act::Change {
            change, outcome, ..
        } => (change.name(), class(outcome)),
        Act::Read { outcome, .. } => ("read", class(outcome)),
    };
    (name, class, why)
}

impl Report<'_> {
    fn tally(&self) -> BTreeMap<(&'static str, &'static str), usize> {
        let mut tally = BTreeMap::new();
        for op in &self.history.ops {
            let (name, class, _) = kind(&op.act);
            let count: &mut usize = tally.entry((name, class)).or_default();
            *count = count.saturating_add(1);
        }
        tally
    }

    /// The commonest reasons operations were not done, each with its count.
    fn reasons(&self) -> Vec<(usize, String)> {
        let mut reasons: BTreeMap<String, usize> = BTreeMap::new();
        for op in &self.history.ops {
            if let (name, class, Some(why)) = kind(&op.act) {
                let why: String = why.chars().take(60).collect();
                let count = reasons.entry(format!("{name} {class}: {why}")).or_default();
                *count = count.saturating_add(1);
            }
        }
        let mut reasons: Vec<(usize, String)> = reasons
            .into_iter()
            .map(|(why, count)| (count, why))
            .collect();
        reasons.sort_by(|first, second| second.cmp(first));
        reasons.truncate(8);
        reasons
    }

    fn summary(&self) -> String {
        let tally = self.tally();
        let flows = self.history.last.first().map_or(0, BTreeMap::len);
        let mut text = format!(
            "seed {} ({}, releases {} the limit): {} operations on {flows} Flows in {:?}; {}; \
             {} stops after a lost round",
            self.plan.seed,
            self.plan.kind.name(),
            if self.plan.past_limit() {
                "past"
            } else {
                "within"
            },
            self.history.ops.len(),
            self.ended,
            self.notes.faults(),
            self.notes.poisoned,
        );
        let kinds = [
            "create",
            "claim",
            "pair claim",
            "extend",
            "complete",
            "fail",
        ];
        for kind in kinds
            .into_iter()
            .chain(["retry", "release", "transition", "cancel", "read"])
        {
            let count = |class| tally.get(&(kind, class)).copied().unwrap_or_default();
            let _written = write!(
                text,
                "\n  {kind}: {} done, {} refused, {} unknown",
                count("done"),
                count("refused"),
                count("unknown"),
            );
        }
        for (count, why) in self.reasons() {
            let _written = write!(text, "\n  {count} x {why}");
        }
        text
    }

    fn failures(&self) -> Vec<String> {
        let mut failures: Vec<String> = self
            .broken
            .iter()
            .take(20)
            .map(|broken| {
                format!(
                    "broke {:?} on {}: {}",
                    broken.rule, broken.flow, broken.detail
                )
            })
            .collect();
        if self.broken.len() > 20 {
            failures.push(format!("... {} broken in all", self.broken.len()));
        }
        failures.extend(
            self.strange
                .iter()
                .take(5)
                .map(|strange| format!("strange: {strange}")),
        );
        failures.extend(self.notes.failed.iter().cloned());
        failures.extend(self.unanswered.iter().cloned());
        let tally = self.tally();
        let done = |kind| tally.get(&(kind, "done")).copied().unwrap_or_default();
        let completed = done("complete");
        if completed < FLOOR {
            failures.push(format!(
                "only {completed} completes were done; the run needs {FLOOR}"
            ));
        }
        for kind in EACH.into_iter().filter(|kind| done(kind) == 0) {
            failures.push(format!("no {kind} was done; the run needs one"));
        }
        failures
    }

    /// The history file: the summary, what failed, the faults, every
    /// operation by when it was sent, and every member's last reads.
    fn text(&self) -> String {
        let mut text = format!("{}\n\nbroken:\n", self.summary());
        for broken in self.broken {
            let _written = writeln!(
                text,
                "  {:?} on {}: {}",
                broken.rule, broken.flow, broken.detail
            );
        }
        text.push_str("\nstrange answers:\n");
        for strange in self.strange {
            let _written = writeln!(text, "  {strange}");
        }
        text.push_str("\nfaults and stops:\n");
        for event in &self.notes.events {
            let _written = writeln!(text, "  {event}");
        }
        text.push_str("\noperations:\n");
        let mut ops: Vec<&Op> = self.history.ops.iter().collect();
        ops.sort_by_key(|op| op.span.start);
        for op in ops {
            let _written = writeln!(text, "{op:?}");
        }
        text.push_str("\nlast reads:\n");
        for (member, reads) in self.history.last.iter().enumerate() {
            for (flow, seen) in reads {
                let _written = writeln!(text, "m{} {flow} {seen:?}", member.saturating_add(1));
            }
        }
        text
    }
}
