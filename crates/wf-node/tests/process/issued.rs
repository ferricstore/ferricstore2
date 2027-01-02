//! Temporary logins (ADR-062) on the wire: an autoscaler issues one for a
//! worker, whose connections last while it is renewed and close when it ends
//! or is revoked; a login of some types touches no Flow of another.

use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::http::{DEFAULT, post};
use super::logins::{Native, Node};
use super::{TestResult, data_dir, group::members};

/// A login as `ACL ISSUE` told it.
#[derive(Clone)]
pub(super) struct Login {
    pub(super) name: String,
    pub(super) password: String,
}

impl Login {
    pub(super) fn of(answer: &Value) -> TestResult<Self> {
        let field = |name: &str| {
            let value = answer["value"][name].as_str();
            value.map(str::to_owned).ok_or(format!("{answer}"))
        };
        Ok(Self {
            name: field("username")?,
            password: field("password")?,
        })
    }

    pub(super) fn pair(&self) -> (&str, &str) {
        (&self.name, &self.password)
    }

    pub(super) fn connect(&self, port: u16) -> TestResult<Native> {
        let mut client = Native::connect(port)?;
        let (status, why) = client.call(&["AUTH", &self.name, &self.password])?;
        if status == 0 {
            Ok(client)
        } else {
            Err(why.into())
        }
    }
}

pub(super) const SCALER: Option<(&str, &str)> = Some(("scaler", "s3cret"));

/// A node with an autoscaler, who may only work and issue.
pub(super) fn node(tag: &str) -> TestResult<Node> {
    let node = Node::start(tag)?;
    node.admin(&[
        "ACL",
        "SETUSER",
        "scaler",
        "on",
        ">s3cret",
        "~acme:*",
        "+@worker",
        "+acl|issue",
    ])?;
    Ok(node)
}

pub(super) fn issue(node: &Node, ttl: &str) -> TestResult<Login> {
    let answer = node.run(
        SCALER,
        &[
            "ACL", "ISSUE", "TTL", ttl, "TYPE", "mail", "~acme:*", "+@worker",
        ],
    )?;
    Login::of(&answer)
}

const CLAIM: [&str; 9] = [
    "FLOW.CLAIM_DUE",
    "mail",
    "WORKER",
    "w1",
    "PARTITION",
    "acme:1",
    "BLOCK",
    "15000",
    "RETURN",
];

pub(super) fn claim() -> Vec<&'static str> {
    CLAIM.iter().copied().chain(["jobs"]).collect()
}

/// A login of two seconds that is renewed goes on, idle or waiting for a
/// Flow, and takes one after the end it began with.
#[test]
fn a_renewed_login_keeps_its_connections() -> TestResult {
    let node = node("issued-renewed")?;
    let login = issue(&node, "2")?;
    let mut idle = login.connect(node.native)?;
    let mut waiting = login.connect(node.native)?;
    waiting.send(&claim())?;
    let began = Instant::now();
    let renewed = node.run(SCALER, &["ACL", "RENEW", &login.name, "TTL", "600"])?;
    assert_eq!(renewed["status"], "ok", "{renewed}");
    std::thread::sleep(Duration::from_millis(3_000).saturating_sub(began.elapsed()));
    assert_eq!(idle.call(&["PING"])?.0, 0);
    node.admin(&["FLOW.CREATE", "f1", "TYPE", "mail", "PARTITION", "acme:1"])?;
    let (status, taken) = waiting.answer()?.ok_or("closed")?;
    assert!(status == 0 && taken.contains("f1"), "{status} {taken}");

    // Revoked, both close at once.
    let gone = node.run(SCALER, &["ACL", "REVOKE", &login.name])?;
    assert_eq!(gone, json!({ "status": "ok", "value": 1 }));
    for client in [&mut idle, &mut waiting] {
        let took = client.closed()?;
        assert!(took < Duration::from_secs(1), "closed after {took:?}");
    }
    assert!(login.connect(node.native).is_err());
    Ok(())
}

/// Without a renewal the connections close at the end, and a claim that
/// waits takes nothing.
#[test]
fn a_login_that_is_not_renewed_ends() -> TestResult {
    let node = node("issued-ends")?;
    let login = issue(&node, "2")?;
    let began = Instant::now();
    let mut idle = login.connect(node.native)?;
    let mut waiting = login.connect(node.native)?;
    waiting.send(&claim())?;
    for client in [&mut idle, &mut waiting] {
        client.closed()?;
        let took = began.elapsed();
        assert!(took > Duration::from_millis(1_500), "{took:?}");
        assert!(took < Duration::from_millis(3_000), "{took:?}");
    }
    let refused = node.run(Some(login.pair()), &["PING"])?;
    assert_eq!(refused, json!({ "refused": 401 }));
    Ok(())
}

/// The autoscaler that is deleted or turned off takes its workers with it.
#[test]
fn the_workers_of_a_deleted_issuer_are_disconnected() -> TestResult {
    let node = node("issued-deleted")?;
    for change in [
        &["ACL", "SETUSER", "scaler", "off"][..],
        &["ACL", "DELUSER", "scaler"],
    ] {
        node.admin(&["ACL", "SETUSER", "scaler", "on"])?;
        let login = issue(&node, "600")?;
        let mut worker = login.connect(node.native)?;
        assert_eq!(worker.call(&["PING"])?.0, 0);
        node.admin(change)?;
        let took = worker.closed()?;
        assert!(took < Duration::from_secs(1), "{change:?}: {took:?}");
        assert!(login.connect(node.native).is_err());
    }
    Ok(())
}

/// One command of `user` on the member with HTTP port `port`.
pub(super) fn ask(port: u16, user: Option<&Login>, command: &Value) -> TestResult<(u16, Value)> {
    let basic = user.map_or_else(
        || DEFAULT.to_owned(),
        |user| super::logins::basic(&user.name, &user.password),
    );
    let body = json!({ "commands": [command] }).to_string();
    let (status, answer) = post(port, Some(&basic), &body)?;
    let answer = serde_json::from_str::<Value>(&answer).unwrap_or(Value::Null);
    Ok((status, answer["results"][0].clone()))
}

/// The answer of the member that leads shard 0, once there is one.
pub(super) fn led(ports: &[u16], command: &Value) -> TestResult<Value> {
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        for port in ports {
            if let Ok((200, answer)) = ask(*port, None, command)
                && answer["status"] == "ok"
            {
                return Ok(answer);
            }
        }
        if Instant::now() > until {
            return Err(format!("no member took {command}").into());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Waits until every member answers `user` with `status`.
pub(super) fn everywhere(ports: &[u16], user: &Login, status: u16) -> TestResult {
    let until = Instant::now() + Duration::from_secs(10);
    let mut seen = Vec::new();
    while Instant::now() < until {
        seen.clear();
        for port in ports {
            seen.push(ask(*port, Some(user), &json!(["PING"]))?.0);
        }
        if seen.iter().all(|each| *each == status) {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    Err(format!("{seen:?}, not {status}").into())
}

/// A login issued on the leader signs in on every member and is revoked on
/// every member.
#[test]
fn a_login_works_on_every_member_of_a_group() -> TestResult {
    let root = data_dir("issued-group")?;
    let group = members(&root, [1, 2, 3], |_| Vec::new())?;
    let ports: Vec<u16> = group.http.values().copied().collect();
    let words = json!(["ACL", "ISSUE", "TTL", "600", "~acme:*", "+@worker"]);
    let login = Login::of(&led(&ports, &words)?)?;
    everywhere(&ports, &login, 200)?;
    let gone = led(&ports, &json!(["ACL", "REVOKE", login.name]))?;
    assert_eq!(gone["value"], 1);
    everywhere(&ports, &login, 401)?;
    drop(group);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// A `default` user that ended keeps no one from signing in: a connection
/// starts without a user, and stays until it says who it is.
#[test]
fn an_ended_default_user_locks_no_one_out() -> TestResult {
    let node = Node::start("issued-default-ended")?;
    node.admin(&["ACL", "SETUSER", "admin", "on", ">s3cret", "~*", "+@all"])?;
    node.admin(&["ACL", "SETUSER", "default", "expireat:1"])?;
    let mut client = Native::connect(node.native)?;
    std::thread::sleep(Duration::from_millis(300));
    let (status, why) = client.call(&["PING"])?;
    assert!(status != 0 && why.contains("NOAUTH"), "{status} {why}");
    let (status, why) = client.call(&["AUTH", "admin", "s3cret"])?;
    assert_eq!(status, 0, "{why}");
    assert_eq!(client.call(&["PING"])?.0, 0);
    Ok(())
}

/// The shortest of three sign-ins as `name` with a wrong secret.
fn refused_in(node: &Node, name: &str) -> TestResult<Duration> {
    let mut shortest = Duration::MAX;
    for _ in 0..3 {
        let mut client = Native::connect(node.native)?;
        let asked = Instant::now();
        let (status, why) = client.call(&["AUTH", name, "wrong"])?;
        shortest = shortest.min(asked.elapsed());
        if status == 0 || !why.contains("WRONGPASS") {
            return Err(format!("{name}: {status} {why}").into());
        }
    }
    Ok(shortest)
}

/// How long a refusal takes does not tell that a login of that name lives:
/// both check a hash of 100,000 rounds. The two are not compared with each
/// other, as a busy machine may hold up either.
#[test]
fn a_wrong_secret_takes_as_long_for_a_login_as_for_no_one() -> TestResult {
    const ROUNDS_TAKE: Duration = Duration::from_millis(5);
    let node = node("issued-timing")?;
    let login = issue(&node, "60")?;
    for name in ["no-one", &login.name] {
        let refused = refused_in(&node, name)?;
        assert!(refused > ROUNDS_TAKE, "{name} refused in {refused:?}");
    }
    Ok(())
}
