//! Key-value commands on a node (ADR-036): each key lives on the shard
//! owning its slot; multi-key reads and deletes fan out and answer in key
//! order; the keys survive a restart, with another shard count too, and a
//! snapshot; a follower answers reads with every acknowledged write.

use std::collections::BTreeMap;
use std::time::Duration;

use wf_application::commands::flow::Term;
use wf_application::commands::kv::{KvService, text};
use wf_application::commands::queue::ServiceError;
use wf_node::composition::{QueueNode, QueueNodeConfig};
use wf_storage::log::GroupLogLimits;

use super::replica::{MEMBERS, open as open_member, peers, serving};
use super::{TestResult, call, directory, open, open_with};

/// Runs text command `line` on `node`.
fn kv(node: &QueueNode, line: &str) -> TestResult<Result<Term, ServiceError>> {
    let mut words = line.split(' ');
    let name = words.next().unwrap_or_default().to_ascii_uppercase();
    let args: Vec<Term> = words.map(Term::text).collect();
    let command = match text::parse(&name, &args) {
        Ok(command) => command,
        Err(error) => return Ok(Err(error)),
    };
    call(|reply| node.kv(command, reply))
}

fn ok(node: &QueueNode, line: &str) -> TestResult<Term> {
    Ok(kv(node, line)??)
}

fn texts(values: &[Option<&str>]) -> Term {
    Term::List(
        values
            .iter()
            .map(|value| value.map_or(Term::Nil, Term::text))
            .collect(),
    )
}

#[test]
fn multi_key_commands_fan_out_and_answer_in_key_order() -> TestResult {
    let directory = directory("kv-fan-out")?;
    let node = open(&directory, 4)?;
    let keys: Vec<String> = (0..20).map(|index| format!("k{index}")).collect();
    for key in &keys {
        assert_eq!(ok(&node, &format!("SET {key} v-{key}"))?, Term::text("OK"));
    }
    let wanted = format!("MGET k3 missing {} k3", keys.join(" "));
    let mut expected = vec![Some("v-k3"), None];
    let values: Vec<String> = keys.iter().map(|key| format!("v-{key}")).collect();
    expected.extend(values.iter().map(|value| Some(value.as_str())));
    expected.push(Some("v-k3"));
    assert_eq!(ok(&node, &wanted)?, texts(&expected));
    assert_eq!(ok(&node, "EXISTS k1 k1 k2 missing")?, Term::Int(3));
    assert_eq!(ok(&node, "DEL k1 k2 k3 missing k1")?, Term::Int(3));
    assert_eq!(ok(&node, "MGET k1 k4")?, texts(&[None, Some("v-k4")]));
    // MSET's keys share a slot, as in Elixir.
    assert_eq!(ok(&node, "MSET {u}a 1 {u}b 2")?, Term::text("OK"));
    assert_eq!(
        kv(&node, "MSET a 1 b 2")?,
        Err(ServiceError::rejected(
            "CROSSSLOT Keys in request don't hash to the same slot".to_owned()
        ))
    );
    assert_eq!(ok(&node, "INCRBY {u}a 41")?, Term::Int(42));
    drop(node);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn keys_survive_a_restart_with_another_shard_count() -> TestResult {
    let directory = directory("kv-restart")?;
    {
        let node = open(&directory, 4)?;
        for index in 0..50 {
            ok(&node, &format!("SET k{index} {index}"))?;
        }
        ok(&node, "DEL k0 k1")?;
        ok(&node, "INCRBY k2 40")?;
        ok(&node, "SET far x PX 100000000")?;
        ok(&node, "SET soon x PX 50")?;
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(ok(&node, "GET soon")?, Term::Nil);
    }
    for shards in [4, 7] {
        let node = open(&directory, shards)?;
        assert_eq!(
            ok(&node, "MGET k0 k1 k2 k49")?,
            texts(&[None, None, Some("42"), Some("49")])
        );
        assert_eq!(ok(&node, "EXISTS soon")?, Term::Int(0));
        let Term::Int(left) = ok(&node, "PTTL far")? else {
            return Err("PTTL answers an integer".into());
        };
        assert!(left > 99_000_000, "{left}");
        drop(node);
    }
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn keys_survive_a_snapshot() -> TestResult {
    let directory = directory("kv-snapshot")?;
    let small = |shards| QueueNodeConfig {
        shards,
        log: GroupLogLimits {
            max_segment_bytes: 4_096,
            ..QueueNodeConfig::default().log
        },
        snapshot_segments: 0,
        ..QueueNodeConfig::default()
    };
    {
        let node = open_with(&directory, small(4))?;
        for index in 0..200 {
            ok(&node, &format!("SET k{index} {index} PX 100000000"))?;
        }
        ok(&node, "SET term-less plain")?;
        assert_eq!(node.snapshot()?, 1);
        ok(&node, "DEL k0")?;
        ok(&node, "SET late 1")?;
    }
    let node = open_with(&directory, small(7))?;
    assert_eq!(
        ok(&node, "MGET k0 k1 k199 term-less late")?,
        texts(&[None, Some("1"), Some("199"), Some("plain"), Some("1")])
    );
    assert_eq!(ok(&node, "TTL term-less")?, Term::Int(-1));
    let Term::Int(left) = ok(&node, "TTL k5")? else {
        return Err("TTL answers an integer".into());
    };
    assert!(left > 99_000, "{left}");
    drop(node);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

#[test]
fn a_follower_reads_every_acknowledged_key_write() -> TestResult {
    let path = directory("kv-replica")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open_member(&path, id, &peers)?);
    }
    let led = serving(&nodes, "probe")?;
    let leader = nodes.get(&led).ok_or("no leader")?;
    for (id, follower) in nodes.iter().filter(|(id, _)| **id != led) {
        for round in 0..10 {
            let key = format!("k{id}-{round}");
            ok(leader, &format!("SET {key} {round}"))?;
            assert_eq!(
                ok(follower, &format!("GET {key}"))?,
                Term::text(&round.to_string())
            );
        }
        ok(leader, &format!("DEL k{id}-0"))?;
        assert_eq!(
            ok(follower, &format!("EXISTS k{id}-0 k{id}-1"))?,
            Term::Int(1)
        );
        assert_eq!(kv(follower, "SET w 1")?, Err(ServiceError::Reroute));
    }
    Ok(())
}
