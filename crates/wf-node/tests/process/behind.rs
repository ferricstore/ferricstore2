//! A member that started and has not caught up with its group does not know
//! the group's users yet (ADR-063): it lets no one in without a password.

use std::time::{Duration, Instant};

use serde_json::json;

use super::data_dir;
use super::group::{Members, members};
use super::issued::{Login, ask, everywhere, led};
use super::logins::Native;
use super::{TestResult, http};

/// What one command answers on a connection that did not sign in, or that
/// signed in with `password`; `None` when the member closed it.
fn open(port: u16, password: Option<&str>) -> TestResult<Option<(u16, String)>> {
    let mut client = Native::connect(port)?;
    if let Some(password) = password {
        client.send(&["AUTH", "default", password])?;
        match client.answer()? {
            Some((0, _)) => {}
            refused => return Ok(refused),
        }
    }
    client.send(&["ACL", "LIST"])?;
    client.answer()
}

/// What [`open`] gets once the member has caught up: until then it says to
/// try again.
fn open_caught_up(port: u16, password: &str) -> TestResult<(u16, String)> {
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        let (status, why) = open(port, Some(password))?.ok_or("closed")?;
        if !why.contains("not reached its group") {
            return Ok((status, why));
        }
        if Instant::now() > until {
            return Err(format!("not caught up: {why}").into());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A group whose `default` has a password, and its members' HTTP ports.
fn guarded(tag: &str) -> TestResult<(std::path::PathBuf, Members)> {
    let root = data_dir(tag)?;
    let group = members(&root, [1, 2, 3], |_| Vec::new())?;
    let ports: Vec<u16> = group.http.values().copied().collect();
    let set = led(
        &ports,
        &json!(["ACL", "SETUSER", "default", "on", ">s3cret"]),
    )?;
    assert_eq!(set["status"], "ok", "{set}");
    // One that had nothing of the group yet would not vote after a restart
    // until all the others answer it (ADR-042). One that does not know of the
    // password yet lets in whoever says any.
    let nobody = Login {
        name: "default".to_owned(),
        password: "wrong".to_owned(),
    };
    everywhere(&ports, &nobody, 401)?;
    Ok((root, group))
}

/// Alone, a member hears of no user of its group: it says so, and answers
/// nothing to who has no password or any. With the others back it knows.
#[test]
fn a_member_that_has_not_caught_up_lets_no_one_in() -> TestResult {
    let (root, mut group) = guarded("behind-alone")?;
    for id in 1..=3 {
        group.kill(id)?;
    }
    group.start(1, Vec::new())?;
    let (port, web) = (group.native(1)?, *group.http.get(&1).ok_or("no port")?);
    // Each waits for the group until the member gives up on it.
    let native = [None, Some("wrong")].map(|password| {
        std::thread::spawn(move || open(port, password).map_err(|error| error.to_string()))
    });
    let list = json!({ "commands": [["ACL", "LIST"]] }).to_string();
    let (status, answer) = http::post(web, Some(http::DEFAULT), &list)?;
    assert_eq!(status, 503, "{answer}");
    for asked in native {
        let (status, why) = asked.join().map_err(|_| "panicked")??.ok_or("closed")?;
        assert!(
            status != 0 && why.contains("not reached its group"),
            "{why}"
        );
    }
    group.start(2, Vec::new())?;
    let (status, why) = open_caught_up(port, "s3cret")?;
    assert_eq!(status, 0, "{why}");
    let (status, why) = open(port, Some("wrong"))?.ok_or("closed")?;
    assert!(status != 0 && why.contains("WRONGPASS"), "{status} {why}");
    drop(group);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// Settings under which a member keeps snapshots, and little log.
fn snapshots() -> Vec<(&'static str, String)> {
    vec![
        ("FERRICSTORE_SNAPSHOT_EVERY", "20".to_owned()),
        ("FERRICSTORE_KEEP_LOGS", "5".to_owned()),
    ]
}

/// A member that started from a snapshot and is cut off signs in no one by
/// the users of it: they may be gone, or have another password by now.
#[test]
fn a_member_that_is_cut_off_signs_in_no_one_by_its_snapshot() -> TestResult {
    let root = data_dir("behind-snapshot")?;
    let mut group = members(&root, [1, 2, 3], |_| snapshots())?;
    let ports: Vec<u16> = group.http.values().copied().collect();
    let rules = json!(["ACL", "SETUSER", "bob", "on", ">old", "~*", "+@all"]);
    led(&ports, &rules)?;
    let kept = root.join("1").join("group-snapshots");
    let taken = || std::fs::read_dir(&kept).is_ok_and(|kept| kept.flatten().count() > 0);
    for flow in 0..400 {
        let create = json!([
            "FLOW.CREATE",
            format!("f{flow}"),
            "TYPE",
            "mail",
            "PARTITION",
            "acme:1"
        ]);
        led(&ports, &create)?;
        if flow > 60 && taken() {
            break;
        }
    }
    assert!(taken(), "no snapshot");
    for id in 1..=3 {
        group.kill(id)?;
    }
    group.start(1, snapshots())?;
    let (port, web) = (group.native(1)?, *group.http.get(&1).ok_or("no port")?);
    let native = std::thread::spawn(move || {
        let mut client = Native::connect(port).map_err(|error| error.to_string())?;
        let answer = client.call(&["AUTH", "bob", "old"]);
        answer.map_err(|error| error.to_string())
    });
    let bob = Login {
        name: "bob".to_owned(),
        password: "old".to_owned(),
    };
    assert_eq!(ask(web, Some(&bob), &json!(["ACL", "LIST"]))?.0, 503);
    let (status, why) = native.join().map_err(|_| "panicked")??;
    assert!(status != 0 && !why.contains("WRONGPASS"), "{status} {why}");
    drop(group);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// A worker that signs in at a member that just started is let in, however
/// far the member is behind: it is not told that its password is wrong.
#[test]
fn a_sign_in_at_a_member_that_just_started_waits_for_it() -> TestResult {
    let (root, mut group) = guarded("behind-worker")?;
    let ports: Vec<u16> = group.http.values().copied().collect();
    let admin = Login {
        name: "default".to_owned(),
        password: "s3cret".to_owned(),
    };
    let rules = json!([
        "ACL", "SETUSER", "worker", "on", ">w", "~acme:*", "+@worker"
    ]);
    let until = Instant::now()
        .checked_add(Duration::from_secs(20))
        .ok_or("no such time")?;
    while !ports.iter().any(|port| {
        ask(*port, Some(&admin), &rules).is_ok_and(|(_, answer)| answer["status"] == "ok")
    }) {
        assert!(Instant::now() < until, "no leader");
        std::thread::sleep(Duration::from_millis(50));
    }
    for id in 1..=3 {
        group.kill(id)?;
        group.start(id, Vec::new())?;
        let mut client = Native::connect(group.native(id)?)?;
        let (status, why) = client.call(&["AUTH", "worker", "w"])?;
        assert_eq!(status, 0, "member {id}: {why}");
    }
    drop(group);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// A group without a password is open, as a node on its own is, and so is a
/// connection made while its members start.
#[test]
fn a_new_group_without_passwords_is_open() -> TestResult {
    let root = data_dir("behind-open")?;
    let group = members(&root, [1, 2, 3], |_| Vec::new())?;
    for id in 1..=3 {
        let (status, why) = open(group.native(id)?, None)?.ok_or("closed")?;
        assert_eq!(status, 0, "member {id}: {why}");
    }
    drop(group);
    std::fs::remove_dir_all(root)?;
    Ok(())
}
