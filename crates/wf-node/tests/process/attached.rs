//! A user limited to some partitions (ADR-030) does not read another's
//! value by attaching its reference to a Flow of its own. A reference is not
//! a secret: it is made of the partition, the Flow's id and a version.

use serde_json::{Value, json};
use wf_application::commands::queue::Partition;

use super::TestResult;
use super::issued::Login;
use super::issued_types::{all, text, typed};
use super::logins::Node;

const SECRET: &str = "their-secret";

fn slot(partition: &str) -> u16 {
    Partition::Named(partition.as_bytes().to_vec()).slot()
}

/// Every command that attaches a reference to a Flow, for `reference` and
/// partition `own`.
fn attaching(own: &str, reference: &str, lease: &Value) -> Vec<Value> {
    let named = json!({ "doc": reference });
    vec![
        typed(
            "FLOW.CREATE",
            0x0201,
            &json!({ "id": "a1", "type": "t", "partition_key": own, "payload_ref": reference }),
        ),
        typed(
            "FLOW.CREATE",
            0x0201,
            &json!({ "id": "a2", "type": "t", "partition_key": own, "value_refs": named }),
        ),
        json!([
            "FLOW.CREATE_MANY",
            own,
            "TYPE",
            "t",
            "PAYLOAD_REF",
            reference,
            "ITEMS",
            "a3"
        ]),
        typed(
            "FLOW.START_AND_CLAIM",
            0x0223,
            &json!({ "id": "a4", "type": "t", "initial_state": "s", "worker": "w",
                     "partition_key": own, "payload_ref": reference }),
        ),
        typed(
            "FLOW.SIGNAL",
            0x020D,
            &json!({ "id": "held", "signal": "s", "partition_key": own, "value_refs": named }),
        ),
        typed(
            "FLOW.SPAWN_CHILDREN",
            0x0220,
            &json!({ "id": "held", "partition_key": own, "group_id": "g",
                     "lease_token": lease, "fencing_token": 1, "from_state": "running",
                     "wait_state": "w", "success": "s", "failure": "f",
                     "children": [{ "id": "a5", "type": "t", "partition_key": own,
                                    "payload_ref": reference }] }),
        ),
        typed(
            "FLOW.TRANSITION",
            0x0205,
            &json!({ "id": "held", "from_state": "queued", "to_state": "b",
                     "lease_token": lease, "fencing_token": 1, "partition_key": own,
                     "payload_ref": reference }),
        ),
        json!([
            "FLOW.TRANSITION_MANY",
            own,
            "queued",
            "b",
            "PAYLOAD_REF",
            reference,
            "ITEMS",
            "held",
            "1",
            lease
        ]),
        typed(
            "FLOW.SCHEDULE.CREATE",
            0x0225,
            &json!({ "id": format!("{own}-s"), "kind": "one_shot", "at_ms": 1,
                     "target": { "id": "a6", "type": "t", "partition_key": own,
                                 "payload_ref": reference } }),
        ),
    ]
}

#[test]
fn a_limited_user_cannot_attach_another_s_value() -> TestResult {
    let node = Node::start("attached")?;
    node.admin(&["ACL", "SETUSER", "acme", "on", ">pw", "~acme:*", "+@flow"])?;
    let acme = Login {
        name: "acme".to_owned(),
        password: "pw".to_owned(),
    };
    // Values are attached within a slot, so it takes a partition of its own
    // in the slot of the other's: one in a thousand names.
    let own = (0..100_000)
        .map(|number| format!("acme:{number}"))
        .find(|own| slot(own) == slot("other:1"))
        .ok_or("no such partition")?;
    node.admin(&[
        "FLOW.CREATE",
        "f",
        "TYPE",
        "t",
        "PARTITION",
        "other:1",
        "PAYLOAD",
        SECRET,
    ])?;
    let theirs = node.admin(&["FLOW.GET", "f", "PARTITION", "other:1"])?;
    let theirs = theirs["payload_ref"].as_str().ok_or("no payload_ref")?;

    let started = typed(
        "FLOW.START_AND_CLAIM",
        0x0223,
        &json!({ "id": "held", "type": "t", "initial_state": "queued", "worker": "w",
                 "partition_key": own, "payload": "mine" }),
    );
    let started = all(&node, &acme, &[started])?;
    let held = started.first().ok_or("no answer")?;
    let lease = &held["value"]["lease_token"];
    assert!(lease.is_string(), "{held}");

    // One request each: they are refused before they change anything.
    let commands = attaching(&own, theirs, lease);
    let mut answers = Vec::new();
    for command in &commands {
        answers.extend(all(&node, &acme, std::slice::from_ref(command))?);
    }
    let mut reads = Vec::new();
    for id in ["held", "a1", "a2", "a3", "a4", "a5", "a6"] {
        let read = json!({ "id": id, "partition_key": own, "payload": true, "values": ["doc"] });
        reads.push(typed("FLOW.GET", 0x0202, &read));
    }
    let seen = json!(all(&node, &acme, &reads)?).to_string();
    assert!(!seen.contains(SECRET), "{seen}");
    for (command, answer) in commands.iter().zip(&answers) {
        let why = answer["error"]["message"].as_str().unwrap_or_default();
        assert!(why.starts_with("NOPERM"), "{command}: {answer}");
    }
    Ok(())
}

/// Its own values it attaches as before, in the same partition.
#[test]
fn a_limited_user_attaches_its_own_values() -> TestResult {
    let node = Node::start("attached-own")?;
    node.admin(&["ACL", "SETUSER", "acme", "on", ">pw", "~acme:*", "+@flow"])?;
    let acme = Login {
        name: "acme".to_owned(),
        password: "pw".to_owned(),
    };
    let put = text("FLOW.VALUE.PUT mine PARTITION acme:1");
    let put = all(&node, &acme, &put)?;
    let reference = put
        .first()
        .and_then(|answer| answer["value"]["ref"].as_str())
        .ok_or("no ref")?;
    let made = [
        typed(
            "FLOW.CREATE",
            0x0201,
            &json!({ "id": "a1", "type": "t", "partition_key": "acme:1",
                     "payload_ref": reference, "value_refs": { "doc": reference } }),
        ),
        json!([
            "FLOW.CREATE_MANY",
            "acme:1",
            "TYPE",
            "t",
            "PAYLOAD_REF",
            reference,
            "ITEMS",
            "a2"
        ]),
        typed(
            "FLOW.GET",
            0x0202,
            &json!({ "id": "a1", "partition_key": "acme:1", "payload": true,
                     "values": ["doc"] }),
        ),
    ];
    let answers = all(&node, &acme, &made)?;
    for (command, answer) in made.iter().zip(&answers) {
        assert_eq!(answer["status"], "ok", "{command}: {answer}");
    }
    let read = answers.last().ok_or("no answer")?;
    assert_eq!(read["value"]["payload"], "mine", "{answers:?}");
    assert_eq!(read["value"]["values"]["doc"], "mine", "{answers:?}");
    Ok(())
}
