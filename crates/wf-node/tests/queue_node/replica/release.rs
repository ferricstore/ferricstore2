//! A release in a group (ADR-048): refused while an older member may read the
//! log, then replicated, its count and history event included.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{QueueService, ServiceError};
use wf_consensus::group::NEWEST;
use wf_node::composition::QueueNode;

use super::super::{TestResult, call, directory};
use super::{MEMBERS, open_with, peers, serving};

type Answer = Result<Term, ServiceError>;

fn run(node: &QueueNode, name: &str, entries: &[(&str, Term)]) -> TestResult<Answer> {
    let options = entries
        .iter()
        .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
        .collect();
    let command = flow::parse(name, &Term::Map(options))?;
    call(|reply| node.execute(command, reply))
}

/// Claims Flow `a` and returns the options that show its lease.
fn claimed(node: &QueueNode) -> TestResult<Vec<(&'static str, Term)>> {
    let options = [("type", "t"), ("worker", "w"), ("partition_key", "p")]
        .into_iter()
        .map(|(key, value)| (key.as_bytes().to_vec(), Term::text(value)))
        .collect();
    let claim = flow::claim::parse("FLOW.CLAIM_DUE", &Term::Map(options))?;
    let jobs = call(|reply| QueueService::claim(node, claim.request, reply))??;
    let job = jobs.first().ok_or("nothing is due")?;
    Ok(vec![
        ("id", Term::Bin(job.id.clone())),
        ("partition_key", Term::text("p")),
        ("lease_token", Term::Bin(job.lease_token.clone())),
        ("fencing_token", Term::int(job.fence)),
    ])
}

#[test]
fn a_group_takes_releases_once_every_member_reads_them() -> TestResult {
    let path = directory("replica-release")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open_with(&path, id, &peers, (0, true))?);
    }
    let leader = serving(&nodes, "probe-1")?;
    let node = nodes.get(&leader).ok_or("no leader")?;
    let named = [("id", Term::text("a")), ("partition_key", Term::text("p"))];
    let mut create = named.to_vec();
    create.extend([("type", Term::text("t")), ("state", Term::text("work"))]);
    run(node, "FLOW.CREATE", &create)??;
    let held = claimed(node)?;
    let before = run(node, "FLOW.GET", &named)??;
    let limit = [("type", Term::text("t")), ("max_releases", Term::Int(5))];
    let mut batch: Vec<(&str, Term)> = vec![("partition_key", Term::text("p"))];
    batch.push((
        "items",
        Term::List(vec![Term::Map(
            held.iter()
                .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
                .collect(),
        )]),
    ));
    for (what, refused) in [
        ("FLOW.RELEASE", run(node, "FLOW.RELEASE", &held)?),
        ("FLOW.RELEASE", run(node, "FLOW.RELEASE_MANY", &batch)?),
        ("max_releases", run(node, "FLOW.POLICY.SET", &limit)?),
    ] {
        assert_eq!(
            refused.map_err(|error| error.to_string()),
            Err(format!(
                "ERR {what} needs format level 2 and this group writes level 1; once every \
                 member runs this release, send CLUSTER.UPGRADE FINALIZE"
            ))
        );
    }
    assert_eq!(run(node, "FLOW.GET", &named)??, before);

    assert_eq!(call(|reply| node.finalize_upgrade(reply))?, Ok(Ok(NEWEST)));
    run(node, "FLOW.POLICY.SET", &limit)??;
    run(node, "FLOW.RELEASE", &held)??;
    let after = run(node, "FLOW.GET", &named)??;
    assert_eq!(after.get(b"releases"), Some(&Term::Int(1)));

    // The member that leads next has it all from its log.
    drop(nodes.remove(&leader));
    let next = serving(&nodes, "probe-2")?;
    let node = nodes.get(&next).ok_or("no next leader")?;
    let until = Instant::now() + Duration::from_secs(10);
    while run(node, "FLOW.GET", &named)?.as_ref() != Ok(&after) {
        if Instant::now() > until {
            return Err("the next leader does not hold the release".into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let policy = run(node, "FLOW.POLICY.GET", &[("type", Term::text("t"))])??;
    assert_eq!(policy.get(b"max_releases"), Some(&Term::Int(5)));
    Ok(())
}
