//! What a type's policy says about reads holds on every member: a follower
//! lists the attributes the policy indexes, whichever shard has the Flows.

use std::collections::BTreeMap;

use wf_application::commands::flow::Term;

use super::super::replica::{MEMBERS, open, peers, serving};
use super::super::{TestResult, directory};
use super::{object, run};

#[test]
fn a_follower_lists_the_attributes_the_leader_lists() -> TestResult {
    let path = directory("replica-reads-policy")?;
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in MEMBERS {
        nodes.insert(id, open(&path, id, &peers)?);
    }
    let led = serving(&nodes, "probe")?;
    let leader = nodes.get(&led).ok_or("no leader")?;
    let indexed = Term::List(vec![Term::text("region")]);
    let policy = vec![("type", Term::text("t")), ("indexed_attributes", indexed)];
    run(leader, "FLOW.POLICY.SET", policy)??;
    // Partitions of every shard.
    let partitions: Vec<String> = (0..16).map(|number| format!("p{number}")).collect();
    for partition in &partitions {
        let entries = vec![
            ("id", Term::text("a")),
            ("type", Term::text("t")),
            ("partition_key", Term::text(partition)),
            ("attributes", object(vec![("region", Term::text("eu"))])),
        ];
        run(leader, "FLOW.CREATE", entries)??;
    }
    for (id, node) in &nodes {
        for partition in &partitions {
            let entries = vec![
                ("type", Term::text("t")),
                ("partition_key", Term::text(partition)),
            ];
            let listed = run(node, "FLOW.ATTRIBUTES", entries)??;
            let one = object(vec![
                ("count", Term::Int(1)),
                ("name", Term::text("region")),
            ]);
            assert_eq!(
                listed,
                Term::List(vec![one]),
                "member {id}, led by {led}, {partition}"
            );
        }
    }
    Ok(())
}
