//! What a type's policy limits holds for each Flow made after it, whichever
//! command makes it: the history, the retention and the active time. The queue
//! path of an independent batch and `FLOW.RUN_STEPS_MANY` gave the node's own
//! limits, so a worker's Flows kept 100,000 events whatever the policy said.

use std::sync::Arc;

use wf_application::commands::flow::Term;
use wf_application::commands::queue::{
    ByteSpan, CreateFlows, ItemOutcome, NewFlow, PackedCreateFlows, PackedCreateItem, QueueService,
    ServiceError,
};
use wf_domain::value::DomainError;
use wf_node::composition::QueueNode;

use super::{events, field, get, int, map, ok, text};
use crate::{TestResult, call, directory, open};

const P: &str = "p";

/// A policy for `flow_type`: 4 events, 3 for a Flow made in `tight`.
fn set_policy(node: &QueueNode, flow_type: &str) -> TestResult<Term> {
    let retention = map(&[("ttl_ms", int(60_000)), ("history_max_events", int(4))]);
    let tight = map(&[("retention", map(&[("history_max_events", int(3))]))]);
    ok(
        node,
        "FLOW.POLICY.SET",
        &[
            ("type", text(flow_type)),
            ("max_active_ms", int(600_000)),
            ("retention", retention),
            ("states", map(&[("tight", tight)])),
        ],
    )
}

/// An independent batch as the typed form of `FLOW.CREATE_MANY` gives it.
fn queue(
    node: &QueueNode,
    flow_type: &str,
    state: &str,
    ids: &[&str],
) -> TestResult<Vec<ItemOutcome>> {
    let flow = |id: &&str| NewFlow {
        id: id.as_bytes().to_vec(),
        partition: Some(P.into()),
        payload: Some(b"work".to_vec()),
    };
    let request = CreateFlows {
        flow_type: flow_type.into(),
        state: state.into(),
        run_at_ms: None,
        priority: 0,
        flows: ids.iter().map(flow).collect(),
    };
    Ok(call(|reply| node.create(request, reply))??)
}

/// The same batch as the SDKs send it, in the compact form.
fn packed(
    node: &QueueNode,
    flow_type: &str,
    state: &str,
    ids: &[&str],
) -> TestResult<Vec<ItemOutcome>> {
    let mut data = Vec::new();
    let mut span = |bytes: &str| -> TestResult<ByteSpan> {
        let start = u32::try_from(data.len())?;
        data.extend_from_slice(bytes.as_bytes());
        Ok(ByteSpan::new(start, u32::try_from(bytes.len())?))
    };
    let (flow_type, state) = (span(flow_type)?, span(state)?);
    let partition = Some(span(P)?);
    let mut items = Vec::new();
    for id in ids {
        items.push(PackedCreateItem {
            id: span(id)?,
            partition: None,
            payload: Some(span("work")?),
        });
    }
    let request = PackedCreateFlows {
        data: Arc::from(data),
        flow_type,
        state,
        partition,
        run_at_ms: None,
        priority: 0,
        items,
    };
    Ok(call(|reply| node.create_many_packed(request, reply))??)
}

fn here(id: &str) -> Vec<(&'static str, Term)> {
    vec![("id", text(id)), ("partition_key", text(P))]
}

/// One Flow of `jobs` in each way there is, by the name of the way.
fn every_way(node: &QueueNode) -> TestResult<Vec<&'static str>> {
    assert_eq!(queue(node, "jobs", "queued", &["queue"])?, [Ok(())]);
    assert_eq!(packed(node, "jobs", "queued", &["packed"])?, [Ok(())]);
    let of = |id: &str, more: &[(&'static str, Term)]| {
        let mut all = here(id);
        all.push(("type", text("jobs")));
        all.extend(more.iter().cloned());
        all
    };
    ok(node, "FLOW.CREATE", &of("create", &[]))?;
    for (id, independent) in [("many", false), ("many-independent", true)] {
        let batch = [
            ("type", text("jobs")),
            ("partition_key", text(P)),
            ("independent", Term::Bool(independent)),
            ("items", Term::List(vec![map(&[("id", text(id))])])),
        ];
        ok(node, "FLOW.CREATE_MANY", &batch)?;
    }
    let start = [("initial_state", text("queued")), ("worker", text("w"))];
    ok(node, "FLOW.START_AND_CLAIM", &of("start", &start))?;
    let steps = [
        ("items", Term::List(vec![map(&here("steps"))])),
        ("type", text("jobs")),
        ("states", Term::List(vec![text("a"), text("b"), text("c")])),
        ("worker", text("w")),
    ];
    assert_eq!(ok(node, "FLOW.RUN_STEPS_MANY", &steps)?, text("OK"));
    let child = map(&[("id", text("child")), ("type", text("jobs"))]);
    let mut spawn = here("create");
    spawn.extend([
        ("group_id", text("g")),
        ("wait", text("none")),
        ("success", text("ok")),
        ("failure", text("bad")),
        ("from_state", text("queued")),
        ("fencing_token", int(0)),
        ("children", Term::List(vec![child])),
    ]);
    ok(node, "FLOW.SPAWN_CHILDREN", &spawn)?;
    Ok(vec![
        "queue",
        "packed",
        "create",
        "many",
        "many-independent",
        "start",
        "steps",
        "child",
    ])
}

/// The limits that a Flow has: events, retention and active time.
fn limits(node: &QueueNode, id: &str) -> TestResult<[Term; 3]> {
    let flow = get(node, id, &here(id)[1..])?;
    Ok(["history_max_events", "retention_ttl_ms", "max_active_ms"].map(|key| field(&flow, key)))
}

#[test]
fn a_flow_has_the_limits_of_its_type_whichever_command_makes_it() -> TestResult {
    let path = directory("policy-limits-ways")?;
    let node = open(&path, 2)?;
    set_policy(&node, "jobs")?;
    let ways = every_way(&node)?;
    let expected = [int(4), int(60_000), int(600_000)];
    let wrong = |node: &QueueNode| -> TestResult<Vec<String>> {
        let mut wrong = Vec::new();
        for id in &ways {
            let found = limits(node, id)?;
            if found != expected {
                wrong.push(format!("{id}: {found:?}"));
            }
        }
        Ok(wrong)
    };
    assert_eq!(wrong(&node)?, Vec::<String>::new());
    for id in ["queue", "packed"] {
        let all = [&here(id)[1..], &[("payload", Term::Bool(true))]].concat();
        assert_eq!(field(&get(&node, id, &all)?, "payload"), text("work"));
    }
    drop(node);
    assert_eq!(wrong(&open(&path, 2)?)?, Vec::<String>::new(), "restarted");
    Ok(())
}

#[test]
fn a_flow_of_a_batch_keeps_as_many_events_as_its_policy_says() -> TestResult {
    let node = open(&directory("policy-limits-events")?, 2)?;
    set_policy(&node, "jobs")?;
    assert_eq!(queue(&node, "jobs", "tight", &["a"])?, [Ok(())]);
    assert_eq!(packed(&node, "jobs", "tight", &["b"])?, [Ok(())]);
    assert_eq!(packed(&node, "jobs", "queued", &["c"])?, [Ok(())]);
    for (id, kept) in [("a", 3), ("b", 3), ("c", 4)] {
        for _ in 0..6 {
            let mut signal = here(id);
            signal.push(("signal", text("tick")));
            ok(&node, "FLOW.SIGNAL", &signal)?;
        }
        assert_eq!(events(&node, id, &here(id)[1..])?.len(), kept, "{id}");
    }
    Ok(())
}

#[test]
fn a_chain_of_steps_keeps_the_events_and_the_time_of_its_policy() -> TestResult {
    let node = open(&directory("policy-limits-steps")?, 2)?;
    set_policy(&node, "jobs")?;
    every_way(&node)?;
    // Four events were written for three steps and an end, so make it more.
    let states = ["tight", "b", "c", "d", "e"].map(text).to_vec();
    let steps = |id: &str, more: &[(&str, Term)]| {
        let mut all = vec![
            ("items", Term::List(vec![map(&here(id))])),
            ("type", text("jobs")),
            ("states", Term::List(states.clone())),
            ("worker", text("w")),
        ];
        all.extend(more.iter().cloned());
        ok(&node, "FLOW.RUN_STEPS_MANY", &all)
    };
    assert_eq!(steps("chain", &[])?, text("OK"));
    assert_eq!(limits(&node, "chain")?[..2], [int(3), int(60_000)]);
    let kept = events(&node, "chain", &here("chain")[1..])?;
    let last = kept.last().map(|event| field(event, "event"));
    assert_eq!((kept.len(), last), (3, Some(text("completed"))));
    // What the command says wins, as with the others.
    assert_eq!(
        steps("own", &[("retention_ttl_ms", int(5_000))])?,
        text("OK")
    );
    assert_eq!(limits(&node, "own")?[..2], [int(3), int(5_000)]);
    Ok(())
}

#[test]
fn a_batch_of_a_type_with_a_policy_refuses_what_one_without_does() -> TestResult {
    let taken = Err(ServiceError::Domain(DomainError::AlreadyExists));
    let node = open(&directory("policy-limits-refusals")?, 1)?;
    set_policy(&node, "jobs")?;
    for flow_type in ["plain", "jobs"] {
        let id = |name: &str| format!("{flow_type}-{name}");
        let (a, b, done) = (id("a"), id("b"), id("done"));
        let asked = [a.as_str(), a.as_str(), "", b.as_str()];
        let refused = [Ok(()), taken.clone(), Err(ServiceError::InvalidId), Ok(())];
        assert_eq!(queue(&node, flow_type, "queued", &asked)?, refused);
        let again = [a.as_str(), b.as_str()];
        let both = [taken.clone(), taken.clone()];
        assert_eq!(packed(&node, flow_type, "queued", &again)?, both);
        // One that is made finished, and is on its way to the disk or there.
        assert_eq!(queue(&node, flow_type, "completed", &[&done])?, [Ok(())]);
        for wait in [0, 300] {
            std::thread::sleep(std::time::Duration::from_millis(wait));
            assert_eq!(packed(&node, flow_type, "queued", &[&done])?, both[..1]);
            assert_eq!(queue(&node, flow_type, "queued", &[&done])?, both[..1]);
        }
    }
    Ok(())
}
