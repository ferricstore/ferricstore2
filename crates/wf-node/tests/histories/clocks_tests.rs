//! The members' clocks (ADR-045, step 4): the offsets a shift draws; and a
//! shift in containers, which moves the wall clock a node gives leases by,
//! while a group whose members' clocks are hours apart keeps its leader.

use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;

use crate::TestResult;
use crate::client;
use crate::clocks::{self, MOST};
use crate::commands::{self, LEASE_MS};
use crate::containers;
use crate::draws::Draws;
use crate::group::{Group, Kind, MEMBERS};

/// An hour, in seconds.
const HOUR: i64 = 3_600;

/// How long the members have to elect a leader.
const WAIT: Duration = Duration::from_secs(120);

/// How long a node may take to read its clock's offset again.
const READS_AGAIN: Duration = Duration::from_secs(3);

#[test]
fn a_shift_sets_a_clock_back_on_the_host_s_or_moves_it_by_seconds_minutes_or_hours() {
    let mut draws = Draws::new(7);
    let offsets: Vec<i64> = (0..400).map(|_| clocks::drawn(&mut draws)).collect();
    assert!(
        offsets.iter().all(|offset| offset.unsigned_abs() <= MOST),
        "{offsets:?}"
    );
    assert!(
        offsets.contains(&0),
        "none on the host's clock: {offsets:?}"
    );
    for (low, high) in [(1, 10), (60, 600), (3_600, MOST)] {
        for sign in [1, -1] {
            let within = |offset: &i64| {
                offset.signum() == sign && (low..=high).contains(&offset.unsigned_abs())
            };
            assert!(
                offsets.iter().any(within),
                "none of {sign} x {low} to {high} s in {offsets:?}"
            );
        }
    }
}

#[test]
#[ignore = "needs Docker, for scripts/histories-containers.sh"]
fn a_member_in_containers_whose_clock_is_shifted_gives_leases_by_it_and_keeps_its_role()
-> TestResult {
    let root = root()?;
    let checked = shifted(&root);
    if checked.is_ok() {
        std::fs::remove_dir_all(&root)?;
    }
    checked.map_err(|error| format!("{error}\nkept in {}", root.display()).into())
}

/// Starts a group in containers under `root` and shifts its leader's clock
/// an hour ahead: a lease it gives then ends an hour later than the host's
/// clock says. Then shifts its peers' clocks an hour each way and its own
/// back: it still leads, with its peers' clocks two hours apart.
fn shifted(root: &Path) -> TestResult {
    let kind = Kind::Containers(containers::node_binary()?);
    let mut group = Group::start(root, &kind, Duration::from_secs(600))?;
    let leader = group.await_leader(WAIT).ok_or("no member led")?;
    group.shift(leader, HOUR)?;
    thread::sleep(READS_AGAIN);
    let port = group.http_ports().get(leader).copied().ok_or("no port")?;
    let ends = lease_ends(port, "p1-clock")?;
    let ahead = ends.saturating_sub(now_ms());
    let hour_ms = HOUR.saturating_mul(1_000);
    if !(hour_ms.saturating_sub(5_000)..=hour_ms.saturating_add(10_000)).contains(&ahead) {
        return Err(format!(
            "a lease of {LEASE_MS} ms on a clock an hour ahead ends {ahead} ms after the host's \
             clock, not about {hour_ms}"
        )
        .into());
    }
    for (member, offset) in (0..MEMBERS).zip([HOUR, -HOUR, HOUR]) {
        let offset = if member == leader { 0 } else { offset };
        group.shift(member, offset)?;
    }
    thread::sleep(READS_AGAIN);
    match group.leader() {
        Some(now) if now == leader => Ok(()),
        now => Err(format!(
            "m{} led, and once clocks were shifted the leader is {now:?}",
            leader.saturating_add(1)
        )
        .into()),
    }
}

/// Creates `flow` on the member at `port` and claims it there: when its
/// lease ends, in milliseconds on the member's clock.
fn lease_ends(port: u16, flow: &str) -> TestResult<i64> {
    let created = commands::create(port, flow).outcome;
    if created.done().is_none() {
        return Err(format!("the create was not done: {created:?}").into());
    }
    let lease = LEASE_MS.to_string();
    let claim: Vec<String> = [
        "FLOW.CLAIM_DUE",
        "h",
        "WORKER",
        "w-clock",
        "LEASE_MS",
        &lease,
        "LIMIT",
        "1",
        "PARTITION",
        commands::partition(flow),
    ]
    .map(String::from)
    .to_vec();
    let claimed = client::send(port, &claim);
    let ends = claimed
        .done()
        .and_then(Value::as_array)
        .and_then(|leases| leases.first())
        .and_then(|lease| lease.get("lease_deadline_ms"))
        .and_then(Value::as_i64);
    ends.ok_or_else(|| format!("no lease in the claim's answer: {claimed:?}").into())
}

/// The host's clock, in milliseconds since the epoch.
fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|since| i64::try_from(since.as_millis()).ok())
        .unwrap_or(i64::MAX)
}

/// A new directory for the test's group.
fn root() -> TestResult<PathBuf> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let path =
        std::env::temp_dir().join(format!("wf-histories-clock-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&path)?;
    Ok(path)
}
