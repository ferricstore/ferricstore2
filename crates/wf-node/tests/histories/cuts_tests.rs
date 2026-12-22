//! Partial cuts (ADR-045, step 9): what each drops and the packet filter's
//! rules that do; and, in containers, who then hears whom, while the group
//! serves on when the leader still hears one follower.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::TestResult;
use crate::client;
use crate::commands;
use crate::containers;
use crate::cuts::{Dropped, dropped, rules};
use crate::faults::Fault;
use crate::group::{Group, Kind, MEMBERS};

/// How long the members have to elect a leader.
const WAIT: Duration = Duration::from_secs(120);

#[test]
fn two_parted_members_drop_each_other_s_traffic_alone() {
    let parted = Dropped {
        at: 0,
        from: vec![2],
        to: vec![2],
    };
    assert_eq!(dropped(Fault::Part, &[0, 2]), Some(parted));
}

#[test]
fn a_deafened_member_drops_what_both_peers_send_and_a_muted_one_what_it_sends_both() {
    let deaf = Dropped {
        at: 1,
        from: vec![0, 2],
        to: vec![],
    };
    assert_eq!(dropped(Fault::Deafen, &[1]), Some(deaf));
    let mute = Dropped {
        at: 1,
        from: vec![],
        to: vec![0, 2],
    };
    assert_eq!(dropped(Fault::Mute, &[1]), Some(mute));
}

#[test]
fn a_fault_that_is_no_partial_cut_drops_nothing() {
    for (fault, members) in [
        (Fault::Kill, vec![1]),
        (Fault::Cut, vec![1]),
        (Fault::CutTwo, vec![0, 1]),
        (Fault::Part, vec![1]),
        (Fault::Mute, vec![]),
    ] {
        assert_eq!(dropped(fault, &members), None, "{fault:?} {members:?}");
    }
}

#[test]
fn the_rules_drop_what_comes_from_some_addresses_and_what_goes_to_others() {
    let from = "chain hears {\ntype filter hook input priority 0; policy accept;\n\
                ip saddr { 10.0.0.1, 10.0.0.2 } drop\n}\n";
    let to = "chain says {\ntype filter hook output priority 0; policy accept;\n\
              ip daddr { 10.0.0.3 } drop\n}\n";
    assert_eq!(
        rules(&["10.0.0.1", "10.0.0.2"], &["10.0.0.3"]),
        format!("table ip wfh {{\n{from}{to}}}")
    );
    // An empty set is not one the filter takes, so it has no chain.
    assert_eq!(
        rules(&["10.0.0.1", "10.0.0.2"], &[]),
        format!("table ip wfh {{\n{from}}}")
    );
    assert_eq!(
        rules(&[], &["10.0.0.3"]),
        format!("table ip wfh {{\n{to}}}")
    );
}

#[test]
#[ignore = "needs Docker, for scripts/histories-containers.sh"]
fn a_partial_cut_in_containers_drops_what_it_names_and_no_more() -> TestResult {
    let root = root()?;
    let checked = partial_cuts(&root);
    if checked.is_ok() {
        std::fs::remove_dir_all(&root)?;
    }
    checked.map_err(|error| format!("{error}\nkept in {}", root.display()).into())
}

/// Starts a group in containers under `root` and strikes it with each
/// partial cut: every member hears those peers, and only those, that the
/// cut leaves it, its clients still reach it, and all hear all again after.
/// Its leader parted from one follower, the group takes a Flow.
fn partial_cuts(root: &Path) -> TestResult {
    let kind = Kind::Containers(containers::node_binary()?);
    let mut group = Group::start(root, &kind, Duration::from_secs(600))?;
    hear(&group, "at first", |_, _| true)?;
    for (fault, struck) in [
        (Fault::Part, vec![0, 1]),
        (Fault::Deafen, vec![1]),
        (Fault::Mute, vec![2]),
    ] {
        let cut = dropped(fault, &struck).ok_or("nothing dropped")?;
        group.drop_traffic(&cut)?;
        hear(&group, &format!("{fault:?} of {struck:?}"), |by, from| {
            let unheard = by == cut.at && cut.from.contains(&from);
            let unsaid = from == cut.at && cut.to.contains(&by);
            !unheard && !unsaid
        })?;
        for port in group.http_ports() {
            if client::probe(port, "/health") != Some(200) {
                return Err(format!("no client reached a member under {fault:?}").into());
            }
        }
        group.pass_traffic(cut.at)?;
        hear(&group, &format!("after {fault:?}"), |_, _| true)?;
    }
    let leader = group.await_leader(WAIT).ok_or("no member led")?;
    let follower = leader.saturating_add(1) % MEMBERS;
    let cut = dropped(Fault::Part, &[leader, follower]).ok_or("nothing dropped")?;
    group.drop_traffic(&cut)?;
    let port = group.http_ports().get(leader).copied().ok_or("no port")?;
    let created = commands::create(port, "p1-parted").outcome;
    if created.done().is_none() {
        return Err(format!("the leader, with one follower left, did not: {created:?}").into());
    }
    group.pass_traffic(cut.at)
}

/// Checks that each member hears each other where `expected(by, from)` says,
/// and nowhere else.
fn hear(group: &Group, when: &str, expected: impl Fn(usize, usize) -> bool) -> TestResult {
    for by in 0..MEMBERS {
        for from in (0..MEMBERS).filter(|&from| from != by) {
            let heard = group.hears(by, from)?;
            if heard != expected(by, from) {
                return Err(format!("{when}: member {by} hears {from}: {heard}").into());
            }
        }
    }
    Ok(())
}

/// A new directory for the test's group.
fn root() -> TestResult<PathBuf> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let path =
        std::env::temp_dir().join(format!("wf-histories-part-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&path)?;
    Ok(path)
}
