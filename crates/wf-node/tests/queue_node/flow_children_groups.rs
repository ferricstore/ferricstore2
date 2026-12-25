//! A parent with more than one group of children, and one nobody waits for:
//! each group's children are its own, and a parent that goes on is due.

use wf_application::commands::flow::Term;
use wf_application::commands::queue::{QueueService, ServiceError};
use wf_node::composition::QueueNode;

use super::flow_children::{claim, field, options, run, text};
use super::{TestResult, directory, open};

struct Spawn<'a> {
    parent: &'a str,
    group: &'a str,
    wait: &'a str,
    success: &'a str,
    children: &'a [&'a str],
}

fn create(node: &QueueNode, id: &str, flow_type: &str) -> TestResult {
    run(
        node,
        "FLOW.CREATE",
        &[
            ("id", text(id)),
            ("type", text(flow_type)),
            ("now_ms", Term::Int(1_000)),
            ("run_at_ms", Term::Int(1_000)),
            ("partition_key", text("p")),
        ],
    )??;
    Ok(())
}

/// Claims the one due Flow of `flow_type` and spawns children under it.
fn spawn(
    node: &QueueNode,
    (flow_type, now): (&str, i64),
    spawn: &Spawn<'_>,
) -> TestResult<Result<Term, ServiceError>> {
    let (_, token, fence) = claim(node, flow_type, now, None)?
        .pop()
        .ok_or("parent not claimed")?;
    let children = spawn
        .children
        .iter()
        .map(|id| options(&[("id", text(id)), ("type", text("child"))]))
        .collect();
    match wf_application::commands::flow::parse(
        "FLOW.SPAWN_CHILDREN",
        &options(&[
            ("id", text(spawn.parent)),
            ("partition_key", text("p")),
            ("lease_token", token),
            ("fencing_token", fence),
            ("group_id", text(spawn.group)),
            ("wait", text(spawn.wait)),
            ("wait_state", text("waiting")),
            ("success", text(spawn.success)),
            ("failure", text("failed")),
            ("now_ms", Term::Int(now)),
            ("children", Term::List(children)),
        ]),
    ) {
        Ok(command) => super::call(|reply| {
            wf_application::commands::flow::FlowService::execute(node, command, reply);
        }),
        Err(error) => Ok(Err(error)),
    }
}

fn state(node: &QueueNode, id: &str) -> TestResult<Term> {
    let flow = run(
        node,
        "FLOW.GET",
        &[("id", text(id)), ("partition_key", text("p"))],
    )??;
    Ok(field(&flow, "state"))
}

/// Completes the claimed child `id`.
fn complete(node: &QueueNode, id: &str, now: i64) -> TestResult {
    let (_, token, fence) = claim(node, "child", now, None)?
        .into_iter()
        .find(|(claimed, _, _)| *claimed == text(id))
        .ok_or("child not claimed")?;
    run(
        node,
        "FLOW.COMPLETE",
        &[
            ("id", text(id)),
            ("partition_key", text("p")),
            ("lease_token", token),
            ("fencing_token", fence),
            ("now_ms", Term::Int(now)),
        ],
    )??;
    Ok(())
}

#[test]
fn a_parent_that_waits_for_no_child_is_due_in_its_next_state() -> TestResult {
    let path = directory("children-wait-none")?;
    {
        let node = open(&path, 4)?;
        create(&node, "par", "tp")?;
        let next = Spawn {
            parent: "par",
            group: "g",
            wait: "none",
            success: "queued",
            children: &["k1"],
        };
        spawn(&node, ("tp", 1_001), &next)??;
        assert_eq!(state(&node, "par")?, text("queued"));
    }
    // Its due time is on disk too.
    let node = open(&path, 3)?;
    let claimed = claim(&node, "tp", 1_002, None)?;
    assert_eq!(claimed.len(), 1);
    assert_eq!(state(&node, "k1")?, text("queued"));
    Ok(())
}

#[test]
fn progress_in_one_group_leaves_the_children_of_another() -> TestResult {
    let node = open(&directory("children-groups")?, 4)?;
    create(&node, "par", "tp")?;
    let background = Spawn {
        parent: "par",
        group: "background",
        wait: "none",
        success: "queued",
        children: &["b1"],
    };
    spawn(&node, ("tp", 1_001), &background)??;
    // `b1` is claimed, so that the claim for `f1` does not take it.
    assert_eq!(claim(&node, "child", 1_002, None)?.len(), 1);
    let waited = Spawn {
        parent: "par",
        group: "waited",
        wait: "any",
        success: "queued",
        children: &["f1", "f2"],
    };
    spawn(&node, ("tp", 1_003), &waited)??;
    complete(&node, "f1", 1_004)?;
    assert_eq!(state(&node, "par")?, text("queued"));
    assert_eq!(state(&node, "f2")?, text("cancelled"));
    assert_eq!(state(&node, "b1")?, text("running"));
    Ok(())
}

#[test]
fn a_spawn_that_ends_its_parent_leaves_the_children_it_made() -> TestResult {
    let node = open(&directory("children-spawn-ends")?, 4)?;
    create(&node, "grand", "tg")?;
    let of_grand = Spawn {
        parent: "grand",
        group: "g",
        wait: "all",
        success: "queued",
        children: &["par"],
    };
    spawn(&node, ("tg", 1_001), &of_grand)??;
    let earlier = Spawn {
        parent: "par",
        group: "earlier",
        wait: "none",
        success: "queued",
        children: &["e1"],
    };
    spawn(&node, ("child", 1_002), &earlier)??;
    // The claim takes `e1` as well, so `par` has to be picked from two.
    let claimed = claim(&node, "child", 1_003, None)?;
    let (_, token, fence) = claimed
        .into_iter()
        .find(|(id, _, _)| *id == text("par"))
        .ok_or("parent not claimed")?;
    run(
        &node,
        "FLOW.SPAWN_CHILDREN",
        &[
            ("id", text("par")),
            ("partition_key", text("p")),
            ("lease_token", token),
            ("fencing_token", fence),
            ("group_id", text("last")),
            ("wait", text("none")),
            ("success", text("completed")),
            ("failure", text("failed")),
            ("now_ms", Term::Int(1_004)),
            (
                "children",
                Term::List(vec![options(&[("id", text("n1")), ("type", text("next"))])]),
            ),
        ],
    )??;
    assert_eq!(state(&node, "par")?, text("completed"));
    assert_eq!(state(&node, "n1")?, text("queued"));
    assert_eq!(state(&node, "e1")?, text("cancelled"));
    // The grandparent waited for `par`.
    assert_eq!(state(&node, "grand")?, text("queued"));
    Ok(())
}

#[test]
fn a_group_never_moves_its_parent_into_running() -> TestResult {
    let node = open(&directory("children-running")?, 4)?;
    create(&node, "par", "tp")?;
    let running = Spawn {
        parent: "par",
        group: "g",
        wait: "none",
        success: "running",
        children: &["k1"],
    };
    assert_eq!(
        spawn(&node, ("tp", 1_001), &running)?,
        Err(ServiceError::rejected(
            "ERR flow running state is only entered by FLOW.CLAIM_DUE".to_owned()
        ))
    );
    Ok(())
}

#[test]
fn a_waiting_claim_wakes_for_a_parent_that_waits_for_no_child() -> TestResult {
    let node = open(&directory("children-wake")?, 4)?;
    create(&node, "par", "tp")?;
    // On the real clock, as the waiting claim is: it must not take over a
    // lease that ended long ago.
    let wall = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
    let (_, token, fence) = claim(&node, "tp", i64::try_from(wall.as_millis())?, None)?
        .pop()
        .ok_or("parent not claimed")?;
    let waiting = wf_application::commands::flow::claim::parse(
        "FLOW.CLAIM_DUE",
        &options(&[
            ("type", text("tp")),
            ("state", text("next")),
            ("partition_key", text("p")),
            ("worker", text("w")),
            ("block_ms", Term::Int(5_000)),
        ]),
    )?;
    let (sender, receiver) = std::sync::mpsc::channel();
    node.claim(
        waiting.request,
        Box::new(move |claimed| {
            let _delivered = sender.send(claimed);
        }),
    );
    std::thread::sleep(std::time::Duration::from_millis(100));
    run(
        &node,
        "FLOW.SPAWN_CHILDREN",
        &[
            ("id", text("par")),
            ("partition_key", text("p")),
            ("lease_token", token),
            ("fencing_token", fence),
            ("group_id", text("g")),
            ("wait", text("none")),
            ("success", text("next")),
            ("failure", text("failed")),
            (
                "children",
                Term::List(vec![options(&[
                    ("id", text("k1")),
                    ("type", text("child")),
                ])]),
            ),
        ],
    )??;
    let claimed = receiver.recv_timeout(std::time::Duration::from_secs(4))??;
    assert_eq!(claimed.len(), 1);
    Ok(())
}
