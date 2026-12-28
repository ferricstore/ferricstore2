//! A new group of nodes raises its format level by itself (ADR-047), and
//! `CLUSTER.UPGRADE` tells and raises it on any transport.

use std::time::{Duration, Instant};

use serde_json::Value;
use wf_consensus::group::NEWEST;

use super::group::members;
use super::http::{DEFAULT, post};
use super::{TestResult, data_dir};

/// `CLUSTER.UPGRADE <sub>`'s result on the node with this HTTP port.
fn upgrade(port: u16, sub: &str) -> TestResult<Value> {
    let body = format!(r#"{{"commands":[["CLUSTER.UPGRADE","{sub}"]]}}"#);
    let (status, answer) = post(port, Some(DEFAULT), &body)?;
    assert_eq!(status, 200, "{answer}");
    Ok(serde_json::from_str::<Value>(&answer)?["results"][0].take())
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
    let group = members(&root, [1, 2, 3], |_| Vec::new())?;
    let ports: Vec<u16> = group.http.values().copied().collect();
    let status = raised(&ports)?;
    let named = status["value"]["members"].as_object().ok_or("no members")?;
    assert_eq!(
        named.keys().collect::<Vec<_>>(),
        ["ferricstore2-1", "ferricstore2-2", "ferricstore2-3"]
    );
    // Asked again, the leader says the level; another names the leader.
    let level = format!("\"value\":{NEWEST}");
    for port in ports {
        let answer = upgrade(port, "FINALIZE")?.to_string();
        assert!(
            answer.contains(&level) || answer.contains("FINALIZE to ferricstore2-"),
            "{answer}"
        );
    }
    drop(group);
    std::fs::remove_dir_all(root)?;
    Ok(())
}
