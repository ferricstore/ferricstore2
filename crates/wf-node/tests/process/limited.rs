//! What a user limited to some keys touches (ADR-030, ADR-062), found in a
//! review: an item of a batch, or a child, whose `partition_key` is null;
//! "every key" matched as if it were a name; and values attached by one who
//! may not read them.

use serde_json::{Value, json};
use wf_application::commands::queue::Partition;

use super::TestResult;
use super::issued::Login;
use super::issued_types::{all, text, typed};
use super::logins::Node;

const SECRET: &str = "their-secret";

/// A user with `rules`.
fn user(node: &Node, name: &str, rules: &[&str]) -> TestResult<Login> {
    node.admin(&[&["ACL", "SETUSER", name, "on", ">pw", "+@flow"], rules].concat())?;
    Ok(Login {
        name: name.to_owned(),
        password: "pw".to_owned(),
    })
}

fn check_refused(command: &Value, answer: &Value) -> TestResult {
    let why = answer["error"]["message"].as_str().unwrap_or_default();
    if why.starts_with("NOPERM") {
        return Ok(());
    }
    Err(format!("{command}: {answer}").into())
}

/// A partition `<name>:<number>` in the slot of `partition`: values are
/// attached and children made within a slot.
fn beside(name: &str, partition: &Partition) -> TestResult<String> {
    (0..200_000)
        .map(|number| format!("{name}:{number}"))
        .find(|own| Partition::Named(own.as_bytes().to_vec()).slot() == partition.slot())
        .ok_or_else(|| "no such partition".into())
}

/// An item that names no partition is in its batch's, also when it says so
/// with a null; so its key is the one that was checked.
#[test]
fn an_item_with_a_null_partition_is_in_its_batch_s() -> TestResult {
    let node = Node::start("null-items")?;
    let acme = user(&node, "acme", &["~acme:*"])?;
    node.admin(&["FLOW.CREATE", "victim", "TYPE", "t"])?;
    let create = json!({ "type": "t", "state": "queued", "partition_key": "acme:1",
                         "items": [{ "id": "new", "partition_key": null }] });
    let change = |id: &str| {
        json!({ "from_state": "queued", "to_state": "b", "partition_key": "acme:1",
                "items": [{ "id": id, "partition_key": null, "fencing_token": 0 }] })
    };
    let cancel = json!({ "partition_key": "acme:1",
                         "items": [{ "id": "victim", "partition_key": null,
                                     "fencing_token": 0 }] });
    let commands = [
        typed("FLOW.CREATE_MANY", 0x020F, &create),
        typed("FLOW.TRANSITION_MANY", 0x0211, &change("victim")),
        typed("FLOW.CANCEL_MANY", 0x0214, &cancel),
        typed("FLOW.TRANSITION_MANY", 0x0211, &change("new")),
    ];
    let answers = all(&node, &acme, &commands)?;
    let victim = node.admin(&["FLOW.GET", "victim"])?;
    assert_eq!(victim["state"], json!("queued"), "{answers:?}");
    let new = node.admin(&["FLOW.GET", "new", "PARTITION", "acme:1"])?;
    assert_eq!(new["state"], json!("b"), "{answers:?}");
    assert_eq!(node.admin(&["FLOW.GET", "new"])?, Value::Null);
    Ok(())
}

/// A child that names no partition is in its parent's, also with a null.
#[test]
fn a_child_with_a_null_partition_is_in_its_parent_s() -> TestResult {
    let node = Node::start("null-child")?;
    let acme = user(&node, "acme", &["~acme:*"])?;
    let own = beside("acme", &Partition::for_new_flow(b"victim", None))?;
    let started = typed(
        "FLOW.START_AND_CLAIM",
        0x0223,
        &json!({ "id": "parent", "type": "t", "initial_state": "s", "worker": "w",
                 "partition_key": own }),
    );
    let started = all(&node, &acme, &[started])?;
    let lease = &started.first().ok_or("no answer")?["value"]["lease_token"];
    let spawn = typed(
        "FLOW.SPAWN_CHILDREN",
        0x0220,
        &json!({ "id": "parent", "partition_key": own, "group_id": "g", "lease_token": lease,
                 "fencing_token": 1, "from_state": "running", "wait_state": "w",
                 "success": "s", "failure": "f",
                 "children": [{ "id": "victim", "type": "t", "partition_key": null }] }),
    );
    let spawned = all(&node, &acme, &[spawn])?;
    assert_eq!(node.admin(&["FLOW.GET", "victim"])?, Value::Null);
    let child = node.admin(&["FLOW.GET", "victim", "PARTITION", &own])?;
    assert_eq!(child["state"], json!("queued"), "{spawned:?}");
    Ok(())
}

/// A command over every partition needs every key. `*` is not a name that a
/// pattern of one byte, or of none that starts with `_`, takes.
#[test]
fn every_partition_takes_a_pattern_of_every_key() -> TestResult {
    let node = Node::start("every-key")?;
    node.admin(&[
        "FLOW.CREATE",
        "hidden",
        "TYPE",
        "t",
        "PARTITION",
        "_other:1",
    ])?;
    let mut commands = text(
        "FLOW.CLAIM_DUE t WORKER w LIMIT 9
         FLOW.RECLAIM t WORKER w LIMIT 9
         FLOW.GET hidden
         FLOW.INFO t",
    );
    let global = json!({ "id": "new", "type": "t", "partition_key": "GLOBAL" });
    commands.push(typed("FLOW.CREATE", 0x0201, &global));
    for (name, pattern) in [("named", "~[^_]*"), ("short", "~?"), ("ends", "~*[*]")] {
        let limited = user(&node, name, &[pattern])?;
        for (command, answer) in commands.iter().zip(all(&node, &limited, &commands)?) {
            check_refused(command, &answer)?;
        }
    }
    let every = user(&node, "every", &["%R~*", "%W~*"])?;
    let answers = all(&node, &every, &commands)?;
    for (command, answer) in commands.iter().zip(answers) {
        assert_eq!(answer["status"], "ok", "{command}: {answer}");
    }
    Ok(())
}

/// To attach a value is to read it: whoever reads the Flow does. A user who
/// may only write there, or whose patterns do not take that partition, is
/// refused.
#[test]
fn a_value_is_attached_by_who_may_read_it() -> TestResult {
    let node = Node::start("attach-reads")?;
    for (number, (name, rules, theirs)) in [
        ("writer", ["%W~*", "%R~acme:*"], "other:1"),
        ("named", ["~[^_]*", "~acme:*"], "_other:1"),
        ("ends", ["~*n", "~acme:*"], "other:2"),
    ]
    .into_iter()
    .enumerate()
    {
        let limited = user(&node, name, &rules)?;
        let own = beside("acme", &Partition::Named(theirs.as_bytes().to_vec()))?;
        let (id, new) = (format!("f{number}"), format!("n{number}"));
        node.admin(&[
            "FLOW.CREATE",
            &id,
            "TYPE",
            "t",
            "PARTITION",
            theirs,
            "PAYLOAD",
            SECRET,
        ])?;
        let flow = node.admin(&["FLOW.GET", &id, "PARTITION", theirs])?;
        let create = typed(
            "FLOW.CREATE",
            0x0201,
            &json!({ "id": new, "type": "t", "partition_key": own,
                     "payload_ref": flow["payload_ref"] }),
        );
        let read = typed(
            "FLOW.GET",
            0x0202,
            &json!({ "id": new, "partition_key": own, "payload": true }),
        );
        let answers = all(&node, &limited, &[create.clone(), read])?;
        assert!(!json!(answers).to_string().contains(SECRET), "{answers:?}");
        check_refused(&create, answers.first().ok_or("no answer")?)?;
    }
    Ok(())
}

/// A claim that spends from a limit touches the limit, as `FLOW.LIMIT.SPEND`
/// does.
#[test]
fn a_claim_spends_from_a_limit_it_may_touch() -> TestResult {
    let node = Node::start("claim-limit")?;
    let acme = user(&node, "acme", &["~acme:*"])?;
    let claim = |scope: &str| {
        let options = json!({ "type": "t", "worker": "w", "partition_key": "acme:1", "limit": 1,
                              "governance_limit_scope": scope, "governance_shard_id": 0 });
        typed("FLOW.CLAIM_DUE", 0x0203, &options)
    };
    let commands = [claim("other:mails"), claim("acme:mails")];
    let answers = all(&node, &acme, &commands)?;
    let [theirs, own] = answers.as_slice() else {
        return Err(format!("{answers:?}").into());
    };
    let told = own.to_string();
    assert!(!told.contains("NOPERM"), "{told}");
    check_refused(&commands[0], theirs)
}

/// The key of a schedule's target is its partition's, `GLOBAL` being every
/// key there as elsewhere.
#[test]
fn a_schedule_for_every_partition_takes_every_key() -> TestResult {
    let node = Node::start("schedule-global")?;
    let limited = user(&node, "limited", &["~GLOBAL", "~acme:*"])?;
    let create = typed(
        "FLOW.SCHEDULE.CREATE",
        0x0225,
        &json!({ "id": "acme:s", "kind": "one_shot", "at_ms": 1,
                 "target": { "id": "x", "type": "t", "partition_key": "GLOBAL" } }),
    );
    let answers = all(&node, &limited, std::slice::from_ref(&create))?;
    check_refused(&create, answers.first().ok_or("no answer")?)
}
