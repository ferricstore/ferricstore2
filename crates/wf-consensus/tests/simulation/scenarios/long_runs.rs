//! Long runs (ADR-041, step 4): the scenarios over many more seeds than the
//! gate tries, a seed at a time on each of the host's CPUs. A run that
//! breaks is told at once, with its seed, whether a second run of the seed
//! ran the same history, and the command that runs it alone, which prints
//! the history of each run. `scripts/simulate-seeds.sh` asks for one; the
//! gate tests the long run itself on disks that lose what they acknowledged.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::super::TestResult;
use super::super::disk::Appends;
use super::super::world::World;
use super::founded::founded;
use super::full_disks::{filled, fitted};
use super::reads_and_roles::served;
use super::{SEEDED, faulty, simulate};

/// How long a long run waits, on the host's clock, for some run to end
/// before it calls the runs still going stuck.
const STUCK: Duration = Duration::from_secs(300);
/// How often a long run tells how far it got, on the host's clock.
const PROGRESS_EVERY: Duration = Duration::from_secs(60);

/// A scenario a long run tries on each seed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Scenario {
    /// Step 1's: a group of three under faults while a client writes.
    Faults,
    /// Step 3's: three voters and a replica under faults while a client
    /// writes, two read, and members change roles and hand over.
    Served,
    /// A group founded with data (ADR-052), its members started one after
    /// another, then as in step 1.
    Founded,
    /// Step 1's on disks that fill up one after another (ADR-060).
    Filled,
    /// Step 1's on disks that lose what they acknowledged: it must break,
    /// so the long run can be tested.
    Lossy,
}

/// What a long run tries on each seed.
const SCENARIOS: [Scenario; 4] = [
    Scenario::Faults,
    Scenario::Served,
    Scenario::Founded,
    Scenario::Filled,
];

/// What one run of a seed left: the history it ran and what it broke.
#[derive(PartialEq, Eq)]
struct Ran {
    history: Vec<String>,
    broken: Option<String>,
}

impl Scenario {
    /// Runs `seed` of this scenario on this thread and checks it.
    fn run(self, seed: u64) -> Ran {
        let ran = catch_unwind(AssertUnwindSafe(|| match self {
            Self::Faults => simulate(seed, faulty(seed, Appends::Kept)),
            Self::Served => simulate(seed, served(seed)),
            Self::Founded => simulate(seed, founded(seed)),
            Self::Filled => simulate(seed, filled(seed)),
            Self::Lossy => simulate(seed, faulty(seed, Appends::Lost)),
        }));
        match ran {
            Ok(Ok(world)) => Ran {
                broken: fitted(&world).err(),
                history: world.history,
            },
            Ok(Err(error)) => Ran::stopped(&format!("the scenario stopped: {error}")),
            Err(panic) => {
                let said = panic
                    .downcast_ref::<&str>()
                    .map(ToString::to_string)
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_default();
                Ran::stopped(&format!("the scenario panicked: {said}"))
            }
        }
    }
}

impl Ran {
    /// A run that stopped before its checks, as `why` says, with the
    /// history its world ran and the panics its tasks met.
    fn stopped(why: &str) -> Self {
        let panics = World::panics();
        let broken = if panics.is_empty() {
            why.to_owned()
        } else {
            format!(
                "{why}\na task panicked: {}",
                panics.join("\na task panicked: ")
            )
        };
        Self {
            history: World::notes(),
            broken: Some(broken),
        }
    }
}

/// A run that broke, as a long run tells it.
#[derive(Debug)]
struct Broke {
    seed: u64,
    scenario: Scenario,
    /// What broke; whether a second run of the seed ran the same history;
    /// the command that runs the seed alone; and the history, when the
    /// long run asked for that one seed.
    report: String,
}

/// What a worker tells: a run began, or ended with what it broke.
enum News {
    Began(u64, Scenario),
    Ended(u64, Scenario, Option<String>),
}

/// Runs each of `scenarios` on each seed of `seeds`, a seed at a time on
/// each of `threads` threads, and tells each run that broke as it ends;
/// the runs that broke, in seed order, or which runs are stuck once none
/// ended for [`STUCK`].
fn long_run(
    seeds: &Range<u64>,
    threads: usize,
    scenarios: &'static [Scenario],
) -> Result<Vec<Broke>, String> {
    let next = Arc::new(AtomicU64::new(seeds.start));
    let alone = seeds.end.saturating_sub(seeds.start) == 1;
    let (listener, receive) = mpsc::channel();
    let mut workers: Vec<JoinHandle<()>> = Vec::new();
    for worker in 0..threads {
        let (next, listener, end) = (Arc::clone(&next), listener.clone(), seeds.end);
        let spawned = thread::Builder::new()
            .name(format!("simulation-{worker}"))
            .spawn(move || work(&next, end, scenarios, alone, &listener));
        workers.push(spawned.map_err(|error| format!("no thread for a long run: {error}"))?);
    }
    drop(listener);
    let runs = seeds
        .end
        .saturating_sub(seeds.start)
        .saturating_mul(u64::try_from(scenarios.len()).unwrap_or(u64::MAX));
    let broke = gather(&receive, runs)?;
    for worker in workers {
        worker
            .join()
            .map_err(|_| "a long run's thread panicked".to_owned())?;
    }
    Ok(broke)
}

/// Runs each of `scenarios` on seeds taken from `next` until `end`, and
/// tells `listener` as each run begins and ends.
fn work(next: &AtomicU64, end: u64, scenarios: &[Scenario], alone: bool, listener: &Sender<News>) {
    loop {
        let seed = next.fetch_add(1, Ordering::Relaxed);
        if seed >= end {
            return;
        }
        for scenario in scenarios {
            if !tell(*scenario, seed, alone, listener) {
                return;
            }
        }
    }
}

/// Runs `seed` of `scenario` and tells `listener` as it begins and ends;
/// whether the long run still listens. A long run of one seed also prints
/// the history of a run that held, so two hosts' runs can be compared.
fn tell(scenario: Scenario, seed: u64, alone: bool, listener: &Sender<News>) -> bool {
    if listener.send(News::Began(seed, scenario)).is_err() {
        return false;
    }
    let ran = scenario.run(seed);
    if alone && ran.broken.is_none() {
        let history = ran.history.join("\n");
        println!("seed {seed} of {scenario:?} held; its history:\n{history}\n");
    }
    let report = ran
        .broken
        .as_deref()
        .map(|broken| report(scenario, seed, &ran, broken, alone));
    listener.send(News::Ended(seed, scenario, report)).is_ok()
}

/// What a long run tells of `seed` of `scenario`, whose run `ran` broke as
/// `broken`, once it ran the seed again to see whether it replays.
fn report(scenario: Scenario, seed: u64, ran: &Ran, broken: &str, alone: bool) -> String {
    let again = scenario.run(seed);
    let replays = if again == *ran {
        "A second run of the seed ran the same history and broke the same way."
    } else {
        "A SECOND RUN OF THE SEED RAN ANOTHER HISTORY: the seed does not replay."
    };
    let mut report = format!(
        "seed {seed} of {scenario:?} broke:\n{broken}\n{replays}\n\
         Run it alone, with its history: bash scripts/simulate-seeds.sh {seed}"
    );
    if alone {
        report.push('\n');
        report.push_str(&ran.history.join("\n"));
    }
    report
}

/// What a long run heard so far.
#[derive(Default)]
struct Heard {
    running: BTreeSet<(u64, Scenario)>,
    ends: u64,
    broke: Vec<Broke>,
}

impl Heard {
    /// Takes in `news`.
    fn take(&mut self, news: News) {
        match news {
            News::Began(seed, scenario) => {
                self.running.insert((seed, scenario));
            }
            News::Ended(seed, scenario, report) => self.ended(seed, scenario, report),
        }
    }

    /// Takes in a run that ended, and prints it at once if it broke.
    fn ended(&mut self, seed: u64, scenario: Scenario, report: Option<String>) {
        self.running.remove(&(seed, scenario));
        self.ends = self.ends.saturating_add(1);
        if let Some(report) = report {
            println!("{report}\n");
            self.broke.push(Broke {
                seed,
                scenario,
                report,
            });
        }
    }
}

/// Gathers what the workers of a long run of `runs` runs tell, and how far
/// it got now and then; the runs that broke, in seed order.
fn gather(receive: &Receiver<News>, runs: u64) -> Result<Vec<Broke>, String> {
    let mut heard = Heard::default();
    let mut told = Instant::now();
    loop {
        match receive.recv_timeout(STUCK) {
            Ok(news) => heard.take(news),
            Err(RecvTimeoutError::Disconnected) => break,
            Err(RecvTimeoutError::Timeout) => {
                return Err(format!(
                    "no run ended in {STUCK:?}; still running: {:?}",
                    heard.running
                ));
            }
        }
        if told.elapsed() >= PROGRESS_EVERY {
            told = Instant::now();
            println!(
                "{} of {runs} runs ended; {} broke",
                heard.ends,
                heard.broke.len()
            );
        }
    }
    heard
        .broke
        .sort_by_key(|broke| (broke.seed, broke.scenario));
    Ok(heard.broke)
}

/// The seeds `WF_SIMULATION_SEEDS` asks for: `FIRST..END`, or one `SEED`.
fn asked_seeds() -> Result<Range<u64>, String> {
    let asked = std::env::var("WF_SIMULATION_SEEDS")
        .map_err(|_| "WF_SIMULATION_SEEDS asks for no seeds".to_owned())?;
    let seed = |text: &str| {
        text.parse::<u64>()
            .map_err(|error| format!("{text:?} is no seed: {error}"))
    };
    let seeds = match asked.split_once("..") {
        Some((first, end)) => seed(first)?..seed(end)?,
        None => seed(&asked).map(|one| one..one.saturating_add(1))?,
    };
    if seeds.is_empty() {
        return Err(format!("WF_SIMULATION_SEEDS={asked} holds no seed"));
    }
    Ok(seeds)
}

/// The threads `WF_SIMULATION_THREADS` asks for; the host's CPUs if none.
fn asked_threads() -> Result<usize, String> {
    match std::env::var("WF_SIMULATION_THREADS") {
        Ok(asked) if !asked.is_empty() => asked
            .parse::<NonZeroUsize>()
            .map(NonZeroUsize::get)
            .map_err(|_| format!("WF_SIMULATION_THREADS={asked} is no number of threads")),
        _ => Ok(thread::available_parallelism().map_or(1, NonZeroUsize::get)),
    }
}

/// A long run: every scenario on every seed `WF_SIMULATION_SEEDS` asks for
/// (`scripts/simulate-seeds.sh`).
#[test]
#[ignore = "a long run over many seeds: run scripts/simulate-seeds.sh"]
fn the_scenarios_hold_over_every_seed_of_a_long_run() -> TestResult {
    if !SEEDED {
        return Err("a long run replays its seeds only on a seeded Tokio: \
                    run scripts/simulate-seeds.sh"
            .into());
    }
    let (seeds, threads) = (asked_seeds()?, asked_threads()?);
    let began = Instant::now();
    let broke = long_run(&seeds, threads, &SCENARIOS)?;
    println!(
        "seeds {seeds:?}, every scenario, on {threads} threads: {} runs broke in {:.0?}",
        broke.len(),
        began.elapsed()
    );
    if broke.is_empty() {
        return Ok(());
    }
    let named: Vec<String> = broke
        .iter()
        .map(|broke| format!("{} of {:?}", broke.seed, broke.scenario))
        .collect();
    Err(format!("seeds that broke: {}", named.join(", ")).into())
}

/// A long run over disks that lose what they acknowledged names each seed
/// that broke, says that a second run of it replayed it, and gives the
/// command that runs it alone; a long run of that one seed prints its
/// history too.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "a seed replays only on a seeded Tokio: run scripts/simulate.sh"
)]
fn a_long_run_names_each_seed_that_broke_and_that_it_replays() -> TestResult {
    let broke = long_run(&(1..3), 2, &[Scenario::Lossy])?;
    let seeds: Vec<u64> = broke.iter().map(|broke| broke.seed).collect();
    assert!(seeds.contains(&1), "seed 1 did not break: {broke:?}");
    for broke in &broke {
        let report = &broke.report;
        assert!(
            report.starts_with(&format!("seed {} of Lossy broke:", broke.seed))
                && report.contains("was lost")
                && report.contains("ran the same history and broke the same way")
                && report.contains(&format!("simulate-seeds.sh {}", broke.seed))
                && !report.contains(" ms  m1 starts"),
            "{report}"
        );
    }
    let alone = long_run(&(1..2), 1, &[Scenario::Lossy])?;
    let [one] = &alone[..] else {
        return Err(format!("a long run of seed 1 told {alone:?}").into());
    };
    assert!(one.report.contains(" ms  m1 starts"), "{}", one.report);
    Ok(())
}
