//! A node short of memory or disk (ADR-054) refuses the requests that start
//! Flows as busy, and goes on with all that finish the ones it has: a Flow
//! that runs may still start its children, or it could never end.

use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{CreateFlows, QueueService, ServiceError};
use wf_node::composition::{Guard, KeepFree, QueueNode, QueueNodeConfig};
use wf_node::metrics::Sources;
use wf_storage::usage::Space;

use super::flow_children::{claim, field};
use super::{TestResult, call, directory, flow as new_flow, open_with};

/// More free space than any disk has: there is nothing left at all.
const NEVER_ENOUGH: Guard = Guard {
    memory: None,
    disk: KeepFree::Bytes(u64::MAX >> 1),
};

/// Half as much again as is free where `path` is: the node is short of it, and
/// not full.
fn a_little_more_than_free(path: &Path) -> TestResult<Guard> {
    let free = Space::of(path).ok_or("the disk does not tell")?.free;
    Ok(Guard {
        memory: None,
        disk: KeepFree::Bytes(free.saturating_add(free >> 1)),
    })
}

fn config(guard: Guard) -> QueueNodeConfig {
    QueueNodeConfig {
        shards: 2,
        schedule_poll: None,
        guard,
        ..QueueNodeConfig::default()
    }
}

fn text(value: &str) -> Term {
    Term::text(value)
}

fn options(entries: &[(&str, Term)]) -> Term {
    Term::Map(
        entries
            .iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
            .collect(),
    )
}

fn run(
    node: &QueueNode,
    name: &str,
    entries: &[(&str, Term)],
) -> TestResult<Result<Term, ServiceError>> {
    let mut entries = entries.to_vec();
    entries.push(("partition_key", text("p")));
    let command = flow::parse(name, &options(&entries))?;
    call(|reply| node.execute(command, reply))
}

fn create(node: &QueueNode, id: &str) -> TestResult<Result<Term, ServiceError>> {
    run(
        node,
        "FLOW.CREATE",
        &[
            ("id", text(id)),
            ("type", text("tp")),
            ("now_ms", Term::Int(1_000)),
        ],
    )
}

/// Every form of a request that starts a Flow of its own.
fn starts(node: &QueueNode) -> TestResult<Vec<(&'static str, bool)>> {
    let busy = |result: Result<Term, ServiceError>| result == Err(ServiceError::Busy);
    let many = [
        ("type", text("tp")),
        ("items", Term::List(vec![Term::List(vec![text("m1")])])),
    ];
    let claimed = [
        ("id", text("s1")),
        ("type", text("tp")),
        ("initial_state", text("step1")),
        ("worker", text("w")),
        ("lease_ms", Term::Int(1_000)),
    ];
    let queued = CreateFlows {
        flow_type: b"tp".to_vec(),
        state: b"queued".to_vec(),
        run_at_ms: None,
        priority: 0,
        flows: vec![new_flow("q1")],
    };
    Ok(vec![
        ("FLOW.CREATE", busy(create(node, "c1")?)),
        (
            "FLOW.CREATE_MANY",
            busy(run(node, "FLOW.CREATE_MANY", &many)?),
        ),
        (
            "FLOW.START_AND_CLAIM",
            busy(run(node, "FLOW.START_AND_CLAIM", &claimed)?),
        ),
        (
            "the queue's create",
            call(|reply| node.create(queued, reply))? == Err(ServiceError::Busy),
        ),
    ])
}

#[test]
fn a_node_short_of_disk_refuses_new_flows_and_finishes_the_ones_it_has() -> TestResult {
    let path = directory("pressure-disk")?;
    let (token, fence) = {
        let node = open_with(&path, config(Guard::default()))?;
        create(&node, "par")??;
        let jobs = claim(&node, "tp", 1_001, None)?;
        let (_, token, fence) = jobs.into_iter().next().ok_or("nothing to claim")?;
        (token, fence)
    };
    let node = open_with(&path, config(a_little_more_than_free(&path)?))?;
    for (form, refused) in starts(&node)? {
        assert!(refused, "{form} was not refused");
    }
    assert_eq!(node.measure().busy_new, 4);
    assert_eq!(node.measure().busy_other, 0);

    // The Flow that runs starts its children, and they run to their end.
    let child = |id: &str| options(&[("id", text(id)), ("type", text("tc"))]);
    let spawned = run(
        &node,
        "FLOW.SPAWN_CHILDREN",
        &[
            ("id", text("par")),
            ("lease_token", token),
            ("fencing_token", fence),
            ("group_id", text("g")),
            ("wait", text("all")),
            ("wait_state", text("waiting")),
            ("success", text("done")),
            ("failure", text("broken")),
            ("now_ms", Term::Int(1_002)),
            ("children", Term::List(vec![child("k0"), child("k1")])),
        ],
    )?;
    assert!(spawned.is_ok(), "{spawned:?}");
    let jobs = claim(&node, "tc", 1_003, None)?;
    assert_eq!(jobs.len(), 2);
    for (id, token, fence) in jobs {
        run(
            &node,
            "FLOW.COMPLETE",
            &[
                ("id", id),
                ("lease_token", token),
                ("fencing_token", fence),
                ("now_ms", Term::Int(1_004)),
            ],
        )??;
    }
    let parent = run(&node, "FLOW.GET", &[("id", text("par"))])??;
    assert_eq!(field(&parent, "state"), text("done"));
    drop(node);

    let node = open_with(&path, config(Guard::default()))?;
    for (form, refused) in starts(&node)? {
        assert!(!refused, "{form} was refused");
    }
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[test]
fn the_metrics_page_says_what_the_node_is_short_of() -> TestResult {
    let path = directory("pressure-page")?;
    let page = |guard| -> TestResult<String> {
        let node = Arc::new(open_with(&path, config(guard))?);
        Ok(Sources::new(node, Arc::new(|| true), SystemTime::now()).page())
    };
    let looks = Guard {
        memory: Some(1 << 50),
        disk: KeepFree::Bytes(1),
    };
    let (roomy, short, blind) = (page(looks)?, page(NEVER_ENOUGH)?, page(Guard::default())?);
    let limit = format!("ferricstore_memory_limit_bytes {}\n", 1_u64 << 50);
    assert!(roomy.contains(&limit), "{roomy}");
    assert!(!blind.contains("ferricstore_memory_limit_bytes"));
    for (page, disk) in [(&roomy, 0), (&short, 1), (&blind, 0)] {
        for (resource, value) in [("memory", 0), ("disk", disk)] {
            for name in ["short_of", "full"] {
                let line = format!("ferricstore_{name}{{resource=\"{resource}\"}} {value}\n");
                assert!(page.contains(&line), "no {line} in {page}");
            }
        }
        let told = |name: &str| -> TestResult<u64> {
            let line = page.lines().find_map(|line| line.strip_prefix(name));
            Ok(line.ok_or("not told")?.trim().parse()?)
        };
        let free = told("ferricstore_disk_free_bytes ")?;
        assert!(free > 0 && free <= told("ferricstore_disk_size_bytes ")?);
    }
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[test]
fn a_node_past_its_memory_refuses_new_flows_where_the_system_tells_what_it_holds() -> TestResult {
    let path = directory("pressure-memory")?;
    let guard = Guard {
        memory: Some(1),
        disk: KeepFree::Nothing,
    };
    {
        let node = open_with(&path, config(Guard::default()))?;
        create(&node, "f1")??;
    }
    let node = Arc::new(open_with(&path, config(guard))?);
    let told = cfg!(target_os = "linux");
    let refused = create(&node, "c1")? == Err(ServiceError::Busy);
    assert_eq!(refused, told);
    // Nor does it take what only adds to the Flow it has, or, with nothing left
    // at all, a signal that moves it on; it goes on with what finishes it
    // (ADR-056, ADR-057).
    let signal = |more: &[(&str, Term)]| {
        let mut entries = vec![("id", text("f1")), ("signal", text("s"))];
        entries.extend_from_slice(more);
        run(&node, "FLOW.SIGNAL", &entries)
    };
    let refused = signal(&[])? == Err(ServiceError::Busy);
    assert_eq!(refused, told);
    let moves = [
        ("if_state", text("queued")),
        ("transition_to", text("paid")),
    ];
    let refused = signal(&moves)? == Err(ServiceError::Busy);
    assert_eq!(refused, told);
    let jobs = claim(&node, "tp", 1_001, None)?;
    let (id, token, fence) = jobs.into_iter().next().ok_or("nothing to claim")?;
    let done = [
        ("id", id),
        ("lease_token", token),
        ("fencing_token", fence),
        ("now_ms", Term::Int(1_002)),
    ];
    run(&node, "FLOW.COMPLETE", &done)??;
    let page = Sources::new(Arc::clone(&node), Arc::new(|| true), SystemTime::now()).page();
    let told = u8::from(told);
    let line = format!("ferricstore_full{{resource=\"memory\"}} {told}\n");
    assert!(page.contains(&line), "{page}");
    drop(node);
    std::fs::remove_dir_all(path)?;
    Ok(())
}
