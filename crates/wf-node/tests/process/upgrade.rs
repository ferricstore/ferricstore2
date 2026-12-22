//! A new group of nodes raises its format level by itself (ADR-047), and
//! `CLUSTER.UPGRADE` tells and raises it on any transport.

use std::path::Path;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use serde_json::Value;
use wf_test_support::ports::loopback;

use super::http::{DEFAULT, http_port, post};
use super::{TestResult, data_dir, serving};

/// `CLUSTER.UPGRADE <sub>`'s result on the node with this HTTP port.
fn upgrade(port: u16, sub: &str) -> TestResult<Value> {
    let body = format!(r#"{{"commands":[["CLUSTER.UPGRADE","{sub}"]]}}"#);
    let (status, answer) = post(port, Some(DEFAULT), &body)?;
    assert_eq!(status, 200, "{answer}");
    Ok(serde_json::from_str::<Value>(&answer)?["results"][0].take())
}

/// Starts three members under `root`, and each one's HTTP port.
fn members(root: &Path) -> TestResult<(Vec<Child>, Vec<u16>)> {
    let mut ports = Vec::new();
    for _member in 0..3 {
        ports.push((loopback()?.port(), loopback()?.port()));
    }
    let nodes: Vec<String> = ports
        .iter()
        .map(|(native, peer)| format!("127.0.0.1:{native}:{peer}"))
        .collect();
    let (mut children, mut https) = (Vec::new(), Vec::new());
    for (id, (native, peer)) in (1_u8..).zip(&ports) {
        let mut node = Command::new(env!("CARGO_BIN_EXE_ferricstore2"));
        node.args(["--port", &native.to_string()])
            .args(["--peer-port", &peer.to_string()])
            .args(["--shards", "2", "--discovery", "static"])
            .args(["--cluster-nodes", &nodes.join(",")])
            .args(["--node-id", &id.to_string()])
            .env("FERRICSTORE_STOP_WITH_STDIN", "true")
            .env("FERRICSTORE_HTTP_ENABLED", "true")
            .env("FERRICSTORE_HTTP_PORT", "0");
        let dir = root.join(id.to_string());
        let (child, line) = serving(node, &dir)?;
        children.push(child);
        https.push(http_port(&line).ok_or("no HTTP port")?);
    }
    Ok((children, https))
}

/// Waits until every node says the group writes the level it can write.
fn raised(ports: &[u16]) -> TestResult<Value> {
    let until = Instant::now() + Duration::from_secs(30);
    loop {
        let mut seen = Vec::new();
        for port in ports {
            seen.push(upgrade(*port, "STATUS")?);
        }
        let done = |answer: &Value| {
            let level = &answer["value"]["active"];
            level.as_i64() > Some(1) && *level == answer["value"]["next"]
        };
        if seen.iter().all(done) {
            return Ok(seen.swap_remove(0));
        }
        if Instant::now() > until {
            return Err(format!("not raised: {seen:?}").into());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn a_new_group_writes_the_newest_level_and_names_its_members() -> TestResult {
    let root = data_dir("upgrade")?;
    let (mut children, ports) = members(&root)?;
    let checked = raised(&ports).and_then(|status| {
        let named = status["value"]["members"].as_object().ok_or("no members")?;
        assert_eq!(
            named.keys().collect::<Vec<_>>(),
            ["ferricstore2-1", "ferricstore2-2", "ferricstore2-3"]
        );
        // Asked again, the leader says the level; another names the leader.
        for port in ports {
            let answer = upgrade(port, "FINALIZE")?.to_string();
            assert!(
                answer.contains("\"value\":2") || answer.contains("FINALIZE to ferricstore2-"),
                "{answer}"
            );
        }
        Ok(())
    });
    for child in &mut children {
        let _killed = child.kill();
        let _waited = child.wait();
    }
    std::fs::remove_dir_all(root)?;
    checked
}
