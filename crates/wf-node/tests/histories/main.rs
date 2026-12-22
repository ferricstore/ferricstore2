//! Histories of real groups under faults (ADR-045): three members of the
//! node binary, as child processes or in containers; clients that create,
//! claim, extend, complete, fail, retry, release, move, cancel and read Flows
//! over HTTP while members are killed, paused and wiped, and, in containers, cut
//! off from their peers, in full or in part, have their wall clocks shifted
//! and lose their power with all they had not synced, one member at a time or
//! a majority together; and a checker that holds every operation's outcome to
//! a small model of a Flow's leases, fences and endings.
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
mod clocks;
mod clocks_tests;
mod commands;
mod commands_tests;
mod containers;
mod containers_tests;
mod cuts;
mod cuts_tests;
mod disks;
mod disks_tests;
mod draws;
mod faults;
mod faults_tests;
mod group;
mod group_tests;
mod history;
mod image;
mod processes;
mod release_tests;
mod run;
mod stops_tests;
mod upgrade;
mod workload;
mod workload_tests;

use group::Kind;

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

/// Runs `WF_HISTORY_RUNS` runs (default one) of `kind`, each with faults
/// for `WF_HISTORY_SECONDS` (default `seconds`), on seeds from the first.
fn runs(kind: &Kind, seconds: u64) -> TestResult {
    let seconds = setting("WF_HISTORY_SECONDS", seconds);
    let runs = setting("WF_HISTORY_RUNS", 1);
    let first = seed();
    for run in 0..runs {
        let seed = first.wrapping_add(run);
        println!(
            "histories ({}): run {run}, seed {seed}, faults for {seconds} s",
            kind.name()
        );
        let plan = run::Plan {
            seed,
            faults_for: Duration::from_secs(seconds),
            kind: kind.clone(),
        };
        println!("{}", run::run(&plan)?);
    }
    Ok(())
}

#[test]
fn a_group_under_kills_pauses_and_wipes_keeps_every_flow_s_leases_and_fences() -> TestResult {
    let seed = seed();
    println!("histories: seed {seed}, faults for 30 s");
    let plan = run::Plan {
        seed,
        faults_for: Duration::from_secs(30),
        kind: Kind::Processes,
    };
    println!("{}", run::run(&plan)?);
    Ok(())
}

#[test]
#[ignore = "long runs, for scripts/histories.sh"]
fn histories_hold_over_long_runs() -> TestResult {
    runs(&Kind::Processes, 300)
}

#[test]
#[ignore = "needs Docker, for scripts/histories-containers.sh"]
fn a_group_in_containers_cut_off_shifted_and_without_power_keeps_every_flow_s_leases_and_fences()
-> TestResult {
    runs(&Kind::Containers(containers::node_binary()?), 30)
}

#[test]
#[ignore = "needs Docker and the last release, for scripts/histories-containers.sh"]
fn a_group_in_containers_is_upgraded_one_member_at_a_time_and_keeps_every_flow() -> TestResult {
    let seed = seed();
    println!("histories: seed {seed}, a rolling upgrade");
    let plan = run::Plan {
        seed,
        faults_for: Duration::from_secs(600),
        kind: Kind::Upgraded {
            old: containers::last_release()?,
            new: containers::node_binary()?,
        },
    };
    println!("{}", run::run(&plan)?);
    Ok(())
}
