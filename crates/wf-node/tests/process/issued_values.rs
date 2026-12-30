//! A temporary login of some Flow types (ADR-062) does not read another
//! type's value by attaching its reference to a Flow of its own.

use serde_json::{Value, json};

use super::TestResult;
use super::issued::Login;
use super::issued_types::{all, typed};
use super::logins::Node;

const SECRET: &str = "pay-secret";

/// A node, a login of type `mail` in `acme:*`, and the references of the
/// payloads of a `pay` and a `mail` Flow there.
fn scene(tag: &str) -> TestResult<(Node, Login, String, String)> {
    let node = Node::start(tag)?;
    let mut refs = Vec::new();
    for (id, flow_type, payload) in [("pay-1", "pay", SECRET), ("mail-0", "mail", "own")] {
        node.admin(&[
            "FLOW.CREATE",
            id,
            "TYPE",
            flow_type,
            "PARTITION",
            "acme:1",
            "PAYLOAD",
            payload,
        ])?;
        let flow = node.admin(&["FLOW.GET", id, "PARTITION", "acme:1"])?;
        refs.push(flow["payload_ref"].as_str().ok_or("no ref")?.to_owned());
    }
    let words = "ACL ISSUE TTL 600 TYPE mail ~acme:* +@flow";
    let words: Vec<_> = words.split(' ').collect();
    let login = Login::of(&node.run(None, &words)?)?;
    let [pay, mail] = <[String; 2]>::try_from(refs).map_err(|refs| format!("{refs:?}"))?;
    Ok((node, login, pay, mail))
}

/// Starts and claims a `mail` Flow and tells its lease.
fn hold(node: &Node, login: &Login, id: &str) -> TestResult<Value> {
    let start = typed(
        "FLOW.START_AND_CLAIM",
        0x0223,
        &json!({ "id": id, "type": "mail", "initial_state": "queued", "worker": "w",
                 "partition_key": "acme:1", "payload": "mine" }),
    );
    let mut answers = all(node, login, &[start])?;
    let lease = answers
        .first_mut()
        .map(|answer| answer["value"]["lease_token"].take());
    lease
        .filter(Value::is_string)
        .ok_or_else(|| format!("{answers:?}").into())
}

/// Each way to attach `reference` to a Flow a `mail` worker makes or holds.
fn attaching(reference: &str, lease: &Value) -> Vec<Value> {
    let own = "acme:1";
    let named = json!({ "doc": reference });
    let held = |state: &str| {
        json!({ "id": "held", "from_state": "queued", "to_state": state,
                "lease_token": lease, "fencing_token": 1, "partition_key": own })
    };
    let with = |mut options: Value, name: &str, value: &Value| {
        options[name] = value.clone();
        options
    };
    let new = |id: &str| json!({ "id": id, "type": "mail", "partition_key": own });
    vec![
        typed(
            "FLOW.CREATE",
            0x0201,
            &with(new("a1"), "payload_ref", &json!(reference)),
        ),
        typed(
            "FLOW.CREATE",
            0x0201,
            &with(new("a2"), "value_refs", &named),
        ),
        typed(
            "FLOW.CREATE_MANY",
            0x020F,
            &json!({ "type": "mail", "state": "queued", "partition_key": own,
                     "items": [{ "id": "a3", "value_refs": named }] }),
        ),
        typed(
            "FLOW.START_AND_CLAIM",
            0x0223,
            &json!({ "id": "a4", "type": "mail", "initial_state": "s", "worker": "w",
                     "partition_key": own, "value_refs": named }),
        ),
        typed(
            "FLOW.SPAWN_CHILDREN",
            0x0220,
            &json!({ "id": "held", "partition_key": own, "group_id": "g",
                     "lease_token": lease, "fencing_token": 1, "from_state": "running",
                     "wait_state": "w", "success": "s", "failure": "f",
                     "children": [{ "id": "a5", "type": "mail", "payload_ref": reference }] }),
        ),
        typed(
            "FLOW.TRANSITION_MANY",
            0x0211,
            &json!({ "from_state": "queued", "to_state": "b", "partition_key": own,
                     "items": [with(held("b"), "value_refs", &named)] }),
        ),
        typed(
            "FLOW.TRANSITION",
            0x0205,
            &with(held("b"), "payload_ref", &json!(reference)),
        ),
    ]
}

#[test]
fn a_login_of_a_type_attaches_no_value_of_another() -> TestResult {
    let (node, login, pay, _) = scene("issued-attach")?;
    let lease = hold(&node, &login, "held")?;
    // Also one of a Flow that is not there yet: it may be another's.
    let later = pay.replace("pay-1", "pay-2");
    for reference in [&later, &pay] {
        for command in attaching(reference, &lease) {
            let answers = all(&node, &login, std::slice::from_ref(&command))?;
            assert!(
                json!(answers).to_string().contains("NOPERM"),
                "{command}: {answers:?}"
            );
        }
    }
    node.admin(&[
        "FLOW.CREATE",
        "pay-2",
        "TYPE",
        "pay",
        "PARTITION",
        "acme:1",
        "PAYLOAD",
        SECRET,
    ])?;
    for id in ["held", "a1", "a2", "a3", "a4", "a5"] {
        let read = json!({ "id": id, "partition_key": "acme:1", "payload": true,
                           "values": ["doc"] });
        let flow = post_admin(&node, &typed("FLOW.GET", 0x0202, &read))?;
        assert!(!flow.to_string().contains(SECRET), "{id}: {flow}");
    }
    Ok(())
}

/// Its own type's values it attaches, and those a Flow it works on holds
/// already, whoever they are of: it reads them there.
#[test]
fn a_login_of_a_type_attaches_its_own_values() -> TestResult {
    let (node, login, pay, mail) = scene("issued-attach-own")?;
    let lease = hold(&node, &login, "held")?;
    for command in attaching(&mail, &lease) {
        if command["command"] == "FLOW.TRANSITION_MANY" {
            continue;
        }
        let answers = all(&node, &login, std::slice::from_ref(&command))?;
        if command["command"] == "FLOW.TRANSITION" {
            // The spawn before it ended the lease.
            assert!(
                !json!(answers).to_string().contains("NOPERM"),
                "{answers:?}"
            );
            continue;
        }
        assert_eq!(answers[0]["status"], "ok", "{command}: {answers:?}");
    }

    let given = json!({ "id": "given", "type": "mail", "partition_key": "acme:1",
                        "value_refs": { "doc": pay } });
    let made = post_admin(&node, &typed("FLOW.CREATE", 0x0201, &given))?;
    assert_eq!(made["status"], "ok", "{made}");
    let claim = typed(
        "FLOW.CLAIM_DUE",
        0x0203,
        &json!({ "type": "mail", "worker": "w", "partition_key": "acme:1", "limit": 9,
                 "return": "jobs" }),
    );
    let claimed = all(&node, &login, &[claim])?;
    let given = claimed[0]["value"]
        .as_array()
        .and_then(|jobs| jobs.iter().find(|job| job["id"] == "given"))
        .ok_or_else(|| format!("{claimed:?}"))?;
    let spawn = typed(
        "FLOW.SPAWN_CHILDREN",
        0x0220,
        &json!({ "id": "given", "partition_key": "acme:1", "group_id": "g",
                 "lease_token": given["lease_token"],
                 "fencing_token": given["fencing_token"], "from_state": "running",
                 "wait_state": "w", "success": "s", "failure": "f",
                 "children": [{ "id": "grandchild", "type": "mail",
                                "value_refs": { "doc": pay } }] }),
    );
    let spawned = all(&node, &login, &[spawn])?;
    assert_eq!(spawned[0]["status"], "ok", "{spawned:?}");
    Ok(())
}

fn post_admin(node: &Node, command: &Value) -> TestResult<Value> {
    let admin = Login {
        name: "default".to_owned(),
        password: String::new(),
    };
    let mut answers = all(node, &admin, std::slice::from_ref(command))?;
    answers.pop().ok_or_else(|| "no answer".into())
}
