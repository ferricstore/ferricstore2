//! Faults that strike a member whose node stopped by itself just before, as
//! a member that loses a round may at any time (ADR-045, step 3): the group
//! notes the stop as the member's own, whatever struck it, and the fault
//! fails nothing. Here the node stops as it does once its standard input
//! closes, with status 0.

use std::fs;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::TestResult;
use crate::containers;
use crate::group::{Group, Kind};

/// Strikes the first member of a group of `kind` with `fault` once its node
/// stopped by itself, unnoted, and checks what the group notes then.
fn struck(kind: &Kind, name: &str, fault: fn(&mut Group) -> TestResult) -> TestResult {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let root = std::env::temp_dir().join(format!(
        "wf-histories-{name}-{}-{nanos}",
        std::process::id()
    ));
    let mut group = Group::start(&root, kind, Duration::from_secs(600))?;
    let outcome = strike_stopped(&mut group, fault);
    drop(group);
    match &outcome {
        Ok(()) => fs::remove_dir_all(&root)?,
        Err(_) => println!("kept in {}", root.display()),
    }
    outcome
}

fn strike_stopped(group: &mut Group, fault: fn(&mut Group) -> TestResult) -> TestResult {
    group.stop_unnoted(0)?;
    fault(group)?;
    let noted: Vec<(usize, Option<i32>)> = group
        .restart_stopped()?
        .iter()
        .map(|(id, status)| (*id, status.code()))
        .collect();
    assert_eq!(noted, vec![(1, Some(0))], "the stops the group noted");
    Ok(())
}

fn kill(group: &mut Group) -> TestResult {
    group.kill(0)
}

fn pause(group: &mut Group) -> TestResult {
    group.pause(0)?;
    group.resume(0)
}

#[test]
fn a_kill_notes_a_member_that_stopped_by_itself_just_before() -> TestResult {
    struck(&Kind::Processes, "kill", kill)
}

#[test]
fn a_pause_passes_over_a_member_that_stopped_by_itself_just_before() -> TestResult {
    struck(&Kind::Processes, "pause", pause)
}

#[test]
#[ignore = "needs Docker, for scripts/histories-containers.sh"]
fn a_kill_in_containers_notes_a_member_that_stopped_by_itself_just_before() -> TestResult {
    struck(&Kind::Containers(containers::node_binary()?), "kill", kill)
}

#[test]
#[ignore = "needs Docker, for scripts/histories-containers.sh"]
fn a_pause_in_containers_passes_over_a_member_that_stopped_by_itself_just_before() -> TestResult {
    struck(
        &Kind::Containers(containers::node_binary()?),
        "pause",
        pause,
    )
}
