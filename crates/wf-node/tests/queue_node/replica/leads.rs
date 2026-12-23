//! A node says that it leads only while it takes commands: `GET /leader`
//! (ADR-038) tells a balancer where to send them.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use wf_test_support::ports::loopback;

use super::super::{TestResult, directory, open as open_alone};
use super::{create, open, peers, serving};

#[test]
fn a_member_leads_from_the_moment_it_takes_commands() -> TestResult {
    let root = directory("replica-leads")?;
    let peers = BTreeMap::from([(7, loopback()?)]);
    for round in 0..10 {
        let node = open(&root, 7, &peers)?;
        let until = Instant::now() + Duration::from_secs(20);
        while !node.leads() {
            assert!(Instant::now() < until, "it does not lead");
        }
        let taken = create(&node, &[format!("f{round}")])?;
        assert!(taken.is_ok(), "round {round}: {taken:?}");
    }
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn one_member_leads_until_it_hands_over_and_a_lone_node_always_does() -> TestResult {
    let root = directory("replica-leads-one")?;
    assert!(open_alone(&root.join("alone"), 2)?.leads());
    let peers = peers()?;
    let mut nodes = BTreeMap::new();
    for id in peers.keys() {
        nodes.insert(*id, open(&root, *id, &peers)?);
    }
    let led = serving(&nodes, "probe")?;
    for (id, node) in &nodes {
        assert_eq!(node.leads(), *id == led, "member {id}, and {led} leads");
    }
    let node = nodes.get(&led).ok_or("the leader")?;
    let next = node.hand_over(Duration::from_secs(10));
    assert!(next.is_some_and(|next| next != led), "{next:?}");
    assert!(!node.leads());
    drop(nodes);
    std::fs::remove_dir_all(root)?;
    Ok(())
}
