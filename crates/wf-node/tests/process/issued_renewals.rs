//! A temporary login with a last end (ADR-064) on the wire: its worker
//! renews it over any transport and works on, until the last end closes its
//! connections whatever it asks for.

use std::thread::sleep;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::TestResult;
use super::issued::{Login, SCALER, ask, claim, led, node};
use super::logins::{Node, wall_ms};
use super::{data_dir, group::members, http::get};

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

/// Every member takes the commands of temporary logins, whoever leads: a
/// worker or the one that issues for it may be connected to any (ADR-064).
/// What one of them answered, it knows itself.
#[test]
fn any_member_of_a_group_issues_renews_and_revokes() -> TestResult {
    let root = data_dir("renewals-group")?;
    let group = members(&root, [1, 2, 3], |_| Vec::new())?;
    let ports: Vec<u16> = group.http.values().copied().collect();
    let words = [
        "ACL", "ISSUE", "TTL", "8", "MAX", "600", "~acme:*", "+@worker",
    ];
    // Waits for the group to lead, and for its format level.
    let first = Login::of(&led(&ports, &json!(words))?)?;
    let began = Instant::now();
    // Each member renews it, often enough whatever else it does meanwhile.
    let renewed = || -> TestResult {
        for port in &ports {
            let renew = json!(["ACL", "RENEW", first.name, "TTL", "8"]);
            let (status, answer) = ask(*port, Some(&first), &renew)?;
            assert_eq!((status, &answer["status"]), (200, &json!("ok")), "{answer}");
        }
        Ok(())
    };
    for port in &ports {
        renewed()?;
        let (_, answer) = ask(*port, None, &json!(words))?;
        assert_eq!(answer["status"], "ok", "{answer}");
        let made = Login::of(&answer)?;
        let (_, listed) = ask(*port, None, &json!(["ACL", "ISSUED"]))?;
        assert!(listed.to_string().contains(&made.name), "{listed}");
        assert_eq!(ask(*port, Some(&made), &json!(["PING"]))?.0, 200);

        // What the one that leads refuses is told as it told it.
        for (who, command, why) in [
            (
                Some(&made),
                json!(["ACL", "RENEW", first.name, "TTL", "8"]),
                "noperm",
            ),
            (Some(&made), json!(["ACL", "REVOKE", made.name]), "noperm"),
            (None, json!(["ACL", "RENEW", "no.one", "TTL", "8"]), "error"),
        ] {
            let (_, answer) = ask(*port, who, &command)?;
            assert_eq!(answer["error"]["code"], why, "{command}: {answer}");
        }

        let (_, gone) = ask(*port, None, &json!(["ACL", "REVOKE", made.name]))?;
        assert_eq!(gone["value"], 1, "{gone}");
        assert_eq!(ask(*port, Some(&made), &json!(["PING"]))?.0, 401);
    }
    while began.elapsed() < Duration::from_secs(11) {
        sleep(Duration::from_millis(1_000));
        renewed()?;
    }
    for port in &ports {
        assert_eq!(ask(*port, Some(&first), &json!(["PING"]))?.0, 200);
    }
    drop(group);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// What the member at `port` answers `login`'s renewal. It looks for a leader for
/// five seconds (`LOOK_FOR`), and a busy machine may take longer to elect one:
/// the renewal is sent again then, but not if it was turned away sooner.
fn renewed_after(port: u16, login: &Login) -> TestResult<(u16, Value)> {
    let renew = json!(["ACL", "RENEW", login.name, "TTL", "20"]);
    for _ in 0..8 {
        let sent = Instant::now();
        let (status, answer) = ask(port, Some(login), &renew)?;
        let turned_away = answer["error"]["code"] == "reroute";
        if !turned_away || sent.elapsed() < Duration::from_secs(5) {
            return Ok((status, answer));
        }
    }
    Err("no member led".into())
}

/// A renewal sent as the leader dies waits for the next one: no worker is
/// turned away for a failover.
#[test]
fn a_renewal_outlives_the_leader() -> TestResult {
    let root = data_dir("renewals-failover")?;
    let mut group = members(&root, [1, 2, 3], |_| Vec::new())?;
    let ports: Vec<u16> = group.http.values().copied().collect();
    let words = [
        "ACL", "ISSUE", "TTL", "20", "MAX", "600", "~acme:*", "+@worker",
    ];
    let login = Login::of(&led(&ports, &json!(words))?)?;
    let leads = |port: &u16| Ok::<_, Box<dyn std::error::Error>>(get(*port, "/leader")?.0 == 200);
    let mut leader = None;
    for (id, port) in &group.http {
        // Known to each of them before its leader goes.
        assert_eq!(ask(*port, Some(&login), &json!(["PING"]))?.0, 200);
        if leads(port)? {
            leader = Some(*id);
        }
    }
    let leader = leader.ok_or("no leader")?;
    group.kill(leader)?;
    let left = group.http.iter().filter(|(id, _)| **id != leader);
    let renewals: Vec<_> = left
        .map(|(_, port)| (*port, login.clone()))
        .map(|(port, login)| {
            std::thread::spawn(move || {
                renewed_after(port, &login).map_err(|error| error.to_string())
            })
        })
        .collect();
    for renewal in renewals {
        let (status, answer) = renewal.join().map_err(|_| "a renewal panicked")??;
        assert_eq!((status, &answer["status"]), (200, &json!("ok")), "{answer}");
    }
    drop(group);
    std::fs::remove_dir_all(root)?;
    Ok(())
}
