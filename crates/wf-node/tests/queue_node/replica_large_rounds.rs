//! Rounds larger than one entry of a group's log takes (ADR-055): a burst of
//! large values went to the group as one entry, which its log refused, and
//! the leader stopped with every change of the burst. A round goes in as many
//! entries as it needs, in order.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use wf_application::commands::flow::{self, FlowService, Term};
use wf_node::composition::{QueueNode, QueueNodeConfig};

use super::replica::{MEMBERS, config, peers, replica, serving};
use super::{TestResult, call, directory};

/// The largest record of these members' logs: the default is 32 MiB.
const RECORD: usize = 1024 * 1024;
const VALUE: usize = 60_000;
/// The Flows of one request: several records together.
const FLOWS: usize = 100;

fn small_records() -> QueueNodeConfig {
    let mut config = config();
    config.log.max_record_bytes = RECORD;
    config
}

fn open(
    path: &Path,
    id: u64,
    peers: &BTreeMap<u64, std::net::SocketAddr>,
) -> TestResult<QueueNode> {
    Ok(QueueNode::open_replicated(
        &path.join(format!("n{id}")),
        small_records(),
        replica(id, peers, (0, true))?,
    )?)
}

fn map(entries: &[(&str, Term)]) -> Term {
    Term::Map(
        entries
            .iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
            .collect(),
    )
}

fn payload(id: &str) -> Vec<u8> {
    let mut bytes = format!("{id}:").into_bytes().repeat(VALUE / id.len());
    bytes.truncate(VALUE);
    bytes
}

fn get(node: &QueueNode, id: &str) -> TestResult<Term> {
    let options = map(&[
        ("id", Term::text(id)),
        ("partition_key", Term::text("p")),
        ("full", Term::Bool(true)),
    ]);
    let command = flow::parse("FLOW.GET", &options)?;
    Ok(call(|reply| node.execute(command, reply))??)
}

#[test]
fn a_round_larger_than_one_entry_commits_in_several_and_the_leader_goes_on() -> TestResult {
    let path = directory("replica-large-rounds")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let leader = serving(&nodes, "probe-a")?;
    let node = nodes.get(&leader).ok_or("no leader")?;
    let ids: Vec<String> = (0..FLOWS).map(|n| format!("flow-{n}")).collect();
    let items = ids
        .iter()
        .map(|id| map(&[("id", Term::text(id)), ("payload", Term::Bin(payload(id)))]))
        .collect();
    let batch = map(&[
        ("partition_key", Term::text("p")),
        ("type", Term::text("large")),
        ("state", Term::text("waiting")),
        ("run_at_ms", Term::Int(9_000_000_000_000)),
        ("items", Term::List(items)),
    ]);
    let command = flow::parse("FLOW.CREATE_MANY", &batch)?;
    call(|reply| node.execute(command, reply))??;
    // Single changes in one burst: each logs its Flow whole.
    let (sender, receiver) = mpsc::channel();
    for id in &ids {
        let put = map(&[
            ("value", Term::Bin(payload(id))),
            ("partition_key", Term::text("p")),
            ("owner_flow_id", Term::text(id)),
            ("name", Term::text("copy")),
        ]);
        let sender = sender.clone();
        let command = flow::parse("FLOW.VALUE.PUT", &put)?;
        node.execute(
            command,
            Box::new(move |outcome| {
                // The test may have failed and dropped the receiver.
                let _delivered = sender.send(outcome);
            }),
        );
    }
    for _ in &ids {
        receiver.recv_timeout(Duration::from_secs(20))??;
    }
    assert_eq!(node.lost(), None);
    let flows: Vec<Term> = ids
        .iter()
        .map(|id| get(node, id))
        .collect::<Result<_, _>>()?;
    // The others hold every change: without this leader one of them leads.
    drop(nodes.remove(&leader));
    let next = serving(&nodes, "probe-b")?;
    let node = nodes.get(&next).ok_or("no next leader")?;
    let until = Instant::now() + Duration::from_secs(10);
    for (id, before) in ids.iter().zip(&flows) {
        while get(node, id)? != *before {
            assert!(Instant::now() < until, "{id} is not as it was");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    Ok(())
}
