//! Workers of a pool learn which partitions to prefer, and their claims take
//! those first (ADR-067, ADR-050); in a group the member that leads tells.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use wf_application::commands::flow::text::{self, Parsed};
use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{QueueService, ServiceError};
use wf_node::composition::QueueNode;

use super::replica::{MEMBERS, open as open_member, peers, serving};
use super::{TestResult, call, directory, open};

/// Runs a command given as text, its words separated by spaces.
fn say(node: &QueueNode, words: &str) -> TestResult<Result<Term, ServiceError>> {
    let words: Vec<Term> = words.split(' ').map(Term::text).collect();
    let (name, args) = words.split_first().ok_or("a command")?;
    let Term::Bin(name) = name else {
        return Err("a name".into());
    };
    match text::parse(name, args)? {
        Parsed::Command(command) => call(|reply| node.execute(command, reply)),
        Parsed::Claim(name, map) => {
            let parsed = flow::claim::parse(name, &map)?;
            let shape = parsed.shape;
            let claimed = call(|reply| node.claim(parsed.request, reply))?;
            Ok(claimed.map(|claimed| flow::claim::reply(shape, claimed)))
        }
    }
}

fn number(answer: &Term, key: &str) -> i64 {
    match answer.get(key.as_bytes()) {
        Some(Term::Int(value)) => *value,
        _ => -1,
    }
}

fn strings(list: Option<&Term>) -> Vec<String> {
    let Some(Term::List(items)) = list else {
        return Vec::new();
    };
    let text = |item: &Term| match item {
        Term::Bin(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        other => format!("{other:?}"),
    };
    items.iter().map(text).collect()
}

const PARTITIONS: [&str; 8] = ["p0", "p1", "p2", "p3", "p4", "p5", "p6", "p7"];

/// The answer to a heartbeat of `worker` for all partitions.
fn beat(node: &QueueNode, worker: &str) -> TestResult<Result<Term, ServiceError>> {
    let all = PARTITIONS.join(" ");
    let words = format!("FLOW.WORKER_HEARTBEAT gpu {worker} TTL 20000 PARTITIONS 8 {all}");
    say(node, &words)
}

fn own(answer: &Term) -> Vec<String> {
    strings(answer.get(b"assigned_partitions"))
}

#[test]
fn each_worker_claims_from_the_partitions_it_was_given_first() -> TestResult {
    let path = directory("workers")?;
    let node = open(&path, 4)?;
    for partition in PARTITIONS {
        for index in 0..4 {
            let id = format!("{partition}-{index}");
            say(
                &node,
                &format!("FLOW.CREATE {id} TYPE jobs PARTITION {partition}"),
            )??;
        }
    }
    let workers = ["w1", "w2", "w3"];
    for worker in workers {
        beat(&node, worker)??;
    }
    let mut given = BTreeSet::new();
    for worker in workers {
        let answer = beat(&node, worker)??;
        assert_eq!(number(&answer, "workers"), 3);
        let own = own(&answer);
        given.extend(own.clone());
        if own.is_empty() {
            continue;
        }
        // As many as wait in its own partitions, so all are from there.
        let limit = own.len() * 4;
        let all = PARTITIONS.join(" ");
        let prefer = format!("PREFER_PARTITIONS {} {}", own.len(), own.join(" "));
        let claim = format!(
            "FLOW.CLAIM_DUE jobs WORKER {worker} LIMIT {limit} PARTITIONS 8 {all} {prefer}"
        );
        let Term::List(jobs) = say(&node, &claim)?? else {
            return Err("no list".into());
        };
        let from = jobs.iter().filter_map(|job| job.get(b"partition_key"));
        let from: BTreeSet<String> = from
            .flat_map(|key| strings(Some(&Term::List(vec![key.clone()]))))
            .collect();
        assert_eq!((jobs.len(), from), (limit, own.into_iter().collect()));
    }
    assert_eq!(given.len(), PARTITIONS.len(), "each is somebody's");
    assert_eq!(say(&node, "FLOW.WORKER_LEAVE gpu w1")??, Term::text("OK"));
    let list = say(&node, "FLOW.WORKERS gpu")??;
    assert_eq!(number(&list, "count"), 2);
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[test]
fn the_member_that_leads_tells_and_the_next_one_comes_to_the_same() -> TestResult {
    let path = directory("workers-group")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open_member(&path, id, &peers)?);
    }
    let first = serving(&nodes, "probe")?;
    let told = |nodes: &BTreeMap<u64, QueueNode>, by: u64| -> TestResult<Vec<Vec<String>>> {
        let node = nodes.get(&by).ok_or("a member")?;
        for worker in ["w1", "w2", "w3"] {
            beat(node, worker)??;
        }
        let answers = ["w3", "w1", "w2"].map(|worker| beat(node, worker));
        answers
            .into_iter()
            .map(|answer| Ok(own(&answer??)))
            .collect()
    };
    let before = told(&nodes, first)?;
    for (id, node) in &nodes {
        if *id != first {
            assert_eq!(beat(node, "w1")?, Err(ServiceError::Reroute));
            let listed = say(node, "FLOW.WORKERS gpu")?;
            assert_eq!(listed, Err(ServiceError::Reroute));
        }
    }
    let leader = nodes.get(&first).ok_or("the leader")?;
    let next = leader.hand_over(Duration::from_secs(10));
    assert!(next.is_some_and(|next| next != first), "{next:?}");
    drop(nodes.remove(&first));
    let second = serving(&nodes, "probe-2")?;
    let node = nodes.get(&second).ok_or("the next leader")?;
    let answer = beat(node, "w2")??;
    assert_eq!(number(&answer, "workers"), 1, "it heard of one so far");
    assert_eq!(answer.get(b"settling"), Some(&Term::Bool(true)));
    assert_eq!(told(&nodes, second)?, before);
    drop(nodes);
    std::fs::remove_dir_all(path)?;
    Ok(())
}
