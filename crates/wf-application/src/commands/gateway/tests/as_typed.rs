//! Commands sent as the typed option map their opcode's frame carries.

use crate::commands::flow::{FlowCommand, Term};
use crate::commands::queue::{MemberRole, ServiceError};

use super::{NOW, Scene, refusal, words};

#[test]
fn command_exec_runs_its_command_as_text() {
    let scene = Scene::new();
    let exec = |options| scene.typed("COMMAND_EXEC", options);
    assert_eq!(
        exec(vec![
            ("command", Term::text("ping")),
            ("args", Term::List(words(&["x"]))),
        ]),
        Ok(Term::text("x"))
    );
    assert_eq!(
        exec(vec![("command", Term::text("PING"))]),
        Ok(Term::text("PONG"))
    );
    assert_eq!(
        exec(vec![("command", Term::text("PING")), ("args", Term::Nil)]),
        Ok(Term::text("PONG"))
    );
    assert_eq!(
        refusal(exec(vec![("args", Term::List(Vec::new()))])),
        "ERR native field command must be binary"
    );
    assert_eq!(
        refusal(exec(vec![
            ("command", Term::text("PING")),
            ("args", Term::text("x")),
        ])),
        "ERR native COMMAND_EXEC args must be a list"
    );
    // Its deadline is the frame's: one that passed runs nothing.
    assert_eq!(
        refusal(exec(vec![
            ("command", Term::text("PING")),
            ("deadline_ms", Term::Int(NOW - 1)),
        ])),
        "ERR native request deadline exceeded"
    );
    assert_eq!(
        exec(vec![
            ("command", Term::text("PING")),
            ("deadline_ms", Term::Int(NOW)),
        ]),
        Ok(Term::text("PONG"))
    );
}

fn claim(extra: Vec<(&'static str, Term)>) -> Vec<(&'static str, Term)> {
    let mut options = vec![("type", Term::text("orders")), ("worker", Term::text("w1"))];
    options.extend(extra);
    options
}

#[test]
fn a_typed_command_loses_its_deadline_and_the_clients_clock() {
    let mut scene = Scene::new();
    let timed = || {
        claim(vec![
            ("deadline_ms", Term::Int(NOW)),
            ("now_ms", Term::Int(5)),
        ])
    };
    assert_eq!(
        scene.typed("FLOW.CLAIM_DUE", timed()),
        Ok(Term::List(Vec::new()))
    );
    scene.client_clock = true;
    assert_eq!(
        scene.typed("FLOW.CLAIM_DUE", timed()),
        Ok(Term::List(Vec::new()))
    );
    assert_eq!(
        refusal(scene.typed(
            "FLOW.CLAIM_DUE",
            claim(vec![("deadline_ms", Term::Int(NOW - 1))])
        )),
        "ERR native request deadline exceeded"
    );
    assert_eq!(
        scene.typed("FLOW.CLAIM_DUE", claim(vec![("deadline_ms", Term::Nil)])),
        Err(ServiceError::BadRequest(
            "ERR native request deadline must be a non-negative integer".to_owned()
        ))
    );
    let seen = scene.node.seen();
    let clocks: Vec<Option<u64>> = seen.claimed.iter().map(|claim| claim.now_ms).collect();
    assert_eq!(
        clocks,
        [None, Some(5)],
        "two claims ran, one late and one bad did not"
    );
}

#[test]
fn a_waiting_claim_ends_with_its_caller() {
    let scene = Scene::new();
    let waiting = claim(vec![("block_ms", Term::Int(50))]);
    assert_eq!(
        scene.typed("FLOW.CLAIM_DUE", waiting),
        Ok(Term::List(Vec::new()))
    );
    assert_eq!(
        scene.typed("FLOW.CLAIM_DUE", claim(vec![])),
        Ok(Term::List(Vec::new()))
    );
    assert_eq!(
        scene.text(
            "FLOW.CLAIM_DUE",
            &words(&["orders", "WORKER", "w1", "BLOCK", "50"])
        ),
        Ok(Term::List(Vec::new()))
    );
    assert_eq!(
        scene.typed("FLOW.RECLAIM", claim(vec![])),
        Ok(Term::List(Vec::new()))
    );
    let seen = scene.node.seen();
    let ends: Vec<bool> = seen
        .claimed
        .iter()
        .map(|claim| claim.cancellation == Some(scene.closed.of(&scene.session, || 0)))
        .collect();
    assert_eq!(ends, [true, false, true, false]);
    let waits: Vec<Option<u64>> = seen.claimed.iter().map(|claim| claim.block_ms).collect();
    assert_eq!(waits, [Some(50), None, Some(50), None]);
    assert_eq!(
        seen.claimed.get(3).map(|claim| claim.states.clone()),
        Some(vec![b"running".to_vec()])
    );
}

#[test]
fn a_compact_only_command_has_no_typed_form() {
    let scene = Scene::new();
    for name in [
        "FLOW.COMPLETE_AND_CLAIM",
        "FLOW.PUSH.SUBSCRIBE",
        "FLOW.PUSH.CREDIT",
        "FLOW.PUSH.UNSUBSCRIBE",
    ] {
        assert_eq!(
            refusal(scene.typed(name, vec![])),
            format!("ERR {name} takes a compact native frame only")
        );
    }
    assert_eq!(scene.node.seen().executed, Vec::<FlowCommand>::new());
}

#[test]
fn member_role_commands_name_members_as_the_slot_table_does() {
    let mut scene = Scene::new();
    assert_eq!(scene.text("cluster.role", &[]), Ok(Term::text("voter")));
    assert_eq!(scene.typed("CLUSTER.ROLE", vec![]), Ok(Term::text("voter")));
    assert_eq!(
        refusal(scene.text("CLUSTER.PROMOTE", &words(&["ferricstore2-2"]))),
        "ERR this node is not in a group"
    );
    scene.grouped = true;
    assert_eq!(
        scene.text("CLUSTER.PROMOTE", &words(&["ferricstore2-2"])),
        Ok(Term::text("OK"))
    );
    assert_eq!(
        scene.typed(
            "CLUSTER.DEMOTE",
            vec![("args", Term::List(words(&["ferricstore2-1"])))]
        ),
        Ok(Term::text("OK"))
    );
    assert_eq!(
        refusal(scene.text("CLUSTER.DEMOTE", &words(&["other"]))),
        "ERR unknown node other; expected one of ferricstore2-1, ferricstore2-2"
    );
    assert_eq!(
        refusal(scene.text("CLUSTER.ROLE", &words(&["x"]))),
        "ERR wrong number of arguments for 'cluster.role' command"
    );
    assert_eq!(
        refusal(scene.typed("CLUSTER.PROMOTE", vec![("args", Term::text("x"))])),
        "ERR native CLUSTER.PROMOTE args must be a list"
    );
    assert_eq!(
        scene.node.seen().roles,
        [(2, MemberRole::Voter), (1, MemberRole::Replica)]
    );
}
