//! Histories of real groups under faults (ADR-045): three members of the
//! node binary as child processes, clients that create, claim, complete and
//! read Flows over HTTP while members are killed, paused and wiped, and a
//! checker that holds every operation's outcome to a small model of a
//! Flow's leases and fences.
//!
//! A run's seed (`WF_HISTORY_SEED`, else the clock) picks its faults, the
//! members they hit and its clients' choices. What the clients choose also
//! follows what the members answered, and when, so a seed does not repeat
//! a run.

#![forbid(unsafe_code)]

use std::time::{Duration, SystemTime, UNIX_EPOCH};

mod checker;
mod checker_tests;
mod client;
mod client_tests;
mod commands;
mod commands_tests;
mod draws;
mod faults;
mod group;
mod history;
mod run;
mod workload;

/// A test's result: any error fails it.
type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// A number from the environment, else `default`.
fn setting(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|text| text.parse().ok())
        .unwrap_or(default)
}

/// The first run's seed: `WF_HISTORY_SEED`, else the clock.
fn seed() -> u64 {
    let clock = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs() ^ u64::from(since.subsec_nanos()));
    setting("WF_HISTORY_SEED", clock)
}

#[test]
fn a_group_under_kills_pauses_and_wipes_keeps_every_flow_s_leases_and_fences() -> TestResult {
    let seed = seed();
    println!("histories: seed {seed}, faults for 30 s");
    let plan = run::Plan {
        seed,
        faults_for: Duration::from_secs(30),
    };
    println!("{}", run::run(&plan)?);
    Ok(())
}

#[test]
#[ignore = "long runs, for scripts/histories.sh"]
fn histories_hold_over_long_runs() -> TestResult {
    let seconds = setting("WF_HISTORY_SECONDS", 300);
    let runs = setting("WF_HISTORY_RUNS", 1);
    let first = seed();
    for run in 0..runs {
        let seed = first.wrapping_add(run);
        println!("histories: run {run}, seed {seed}, faults for {seconds} s");
        let plan = run::Plan {
            seed,
            faults_for: Duration::from_secs(seconds),
        };
        println!("{}", run::run(&plan)?);
    }
    Ok(())
}
