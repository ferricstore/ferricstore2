//! A temporary login with a last end (ADR-062) on the wire: its worker
//! renews it over any transport and works on, until the last end closes its
//! connections whatever it asks for.

use std::thread::sleep;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::TestResult;
use super::issued::{Login, SCALER, ask, claim, led, node};
use super::logins::{Node, wall_ms};
use super::{data_dir, group::members};

/// A login of `ttl` seconds that renews itself for up to `max`.
fn issue(node: &Node, ttl: &str, max: &str) -> TestResult<Login> {
    let answer = node.run(
        SCALER,
        &[
            "ACL", "ISSUE", "TTL", ttl, "MAX", max, "TYPE", "mail", "~acme:*", "+@worker",
        ],
    )?;
    Login::of(&answer)
}

/// How long after `began` each of its connections closed.
fn closed_after(began: Instant, clients: [&mut super::logins::Native; 2]) -> TestResult<Duration> {
    for client in clients {
        client.closed()?;
    }
    Ok(began.elapsed())
}

/// A worker that renews itself goes on, idle or waiting, past the end it
/// began with, and is turned away at the last one.
#[test]
fn a_worker_renews_itself_until_its_last_end() -> TestResult {
    let node = node("renewals-worker")?;
    let login = issue(&node, "3", "8")?;
    let began = Instant::now();
    let mut idle = login.connect(node.native)?;
    let mut waiting = login.connect(node.native)?;
    waiting.send(&claim())?;
    let mut worker = login.connect(node.native)?;
    let renew = ["ACL", "RENEW", &login.name, "TTL", "3"];
    while began.elapsed() < Duration::from_millis(4_500) {
        sleep(Duration::from_millis(500));
        let (status, why) = worker.call(&renew)?;
        assert_eq!(status, 0, "after {:?}: {why}", began.elapsed());
    }
    // Past its first end it still takes what it waited for.
    assert_eq!(idle.call(&["PING"])?.0, 0);
    node.admin(&["FLOW.CREATE", "f1", "TYPE", "mail", "PARTITION", "acme:1"])?;
    let (status, taken) = waiting.answer()?.ok_or("closed")?;
    assert!(status == 0 && taken.contains("f1"), "{status} {taken}");

    // It goes on asking, and ends all the same.
    while began.elapsed() < Duration::from_secs(12) {
        sleep(Duration::from_millis(200));
        if worker.send(&renew).is_err() || worker.answer().ok().flatten().is_none() {
            break;
        }
    }
    let took = closed_after(began, [&mut idle, &mut waiting])?;
    assert!(took > Duration::from_secs(7), "closed after {took:?}");
    assert!(took < Duration::from_secs(11), "closed after {took:?}");
    assert!(login.connect(node.native).is_err());
    let refused = node.run(Some(login.pair()), &["PING"])?;
    assert_eq!(refused, json!({ "refused": 401 }));
    Ok(())
}

/// A renewal over HTTP keeps the login's native connections, and tells both
/// ends.
#[test]
fn a_worker_renews_itself_over_http() -> TestResult {
    let node = node("renewals-http")?;
    let login = issue(&node, "3", "600")?;
    let began = Instant::now();
    let mut idle = login.connect(node.native)?;
    while began.elapsed() < Duration::from_millis(4_500) {
        sleep(Duration::from_millis(700));
        let renew = ["ACL", "RENEW", &login.name, "TTL", "600"];
        let answer = node.run(Some(login.pair()), &renew)?;
        let end = |field: &str| answer["value"][field].as_u64().unwrap_or(0);
        let now = wall_ms()?;
        let (ends, last) = (end("expires_at_ms"), end("max_expires_at_ms"));
        assert!(ends > now + 1_000 && ends <= now + 3_000, "{now} {answer}");
        assert!(last > now + 580_000, "{now} {answer}");
    }
    assert_eq!(idle.call(&["PING"])?.0, 0);
    // Not another's, nor one that was issued to be renewed by its issuer.
    let other = super::issued::issue(&node, "600")?;
    for (user, name) in [
        (&login, &other.name),
        (&other, &other.name),
        (&other, &login.name),
    ] {
        let answer = node.run(Some(user.pair()), &["ACL", "RENEW", name, "TTL", "60"])?;
        assert_eq!(answer["error"]["code"], "noperm", "{answer}");
    }
    Ok(())
}

/// Renewed on the member that leads, a login stays on every member; another
/// member names the one to ask, or takes it there itself.
#[test]
fn a_worker_of_a_group_renews_itself() -> TestResult {
    let root = data_dir("renewals-group")?;
    let group = members(&root, [1, 2, 3], |_| Vec::new())?;
    let ports: Vec<u16> = group.http.values().copied().collect();
    let words = json!([
        "ACL", "ISSUE", "TTL", "8", "MAX", "600", "~acme:*", "+@worker"
    ]);
    let login = Login::of(&led(&ports, &words)?)?;
    let began = Instant::now();
    let mut renewed = 0_u32;
    while began.elapsed() < Duration::from_secs(11) {
        sleep(Duration::from_millis(1_000));
        for port in &ports {
            let renew = json!(["ACL", "RENEW", login.name, "TTL", "8"]);
            let (status, answer): (u16, Value) = ask(*port, Some(&login), &renew)?;
            assert_eq!(status, 200, "{answer}");
            let elsewhere = answer["error"]["code"] == "reroute";
            assert!(answer["status"] == "ok" || elsewhere, "{answer}");
            renewed += u32::from(!elsewhere);
        }
    }
    assert!(renewed > 5, "{renewed} renewals");
    for port in &ports {
        assert_eq!(ask(*port, Some(&login), &json!(["PING"]))?.0, 200);
    }
    drop(group);
    std::fs::remove_dir_all(root)?;
    Ok(())
}
