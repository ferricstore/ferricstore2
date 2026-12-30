//! What a worker reads on a temporary login (ADR-062): the Flows of its
//! types and partitions with `FLOW.GET`, as a push worker does, and their
//! values by reference, as a step that runs again does. No other's.

use serde_json::{Value, json};

use super::TestResult;
use super::issued::Login;
use super::issued_types::{all, text, typed};
use super::logins::Node;

/// A node with a Flow of `mail` in `acme:1`, one of `pay` beside it and one
/// of `mail` in another tenant's partition, and a login for the first.
fn scene(tag: &str) -> TestResult<(Node, Login)> {
    let node = Node::start(tag)?;
    for (id, flow_type, partition) in [
        ("mail-1", "mail", "acme:1"),
        ("pay-1", "pay", "acme:1"),
        ("theirs", "mail", "other:1"),
    ] {
        node.admin(&[
            "FLOW.CREATE",
            id,
            "TYPE",
            flow_type,
            "PARTITION",
            partition,
            "PAYLOAD",
            id,
        ])?;
    }
    let words = "ACL ISSUE TTL 600 TYPE mail ~acme:* +@worker";
    let words: Vec<_> = words.split(' ').collect();
    let login = Login::of(&node.run(None, &words)?)?;
    Ok((node, login))
}

/// Where the payload of a Flow is.
fn payload_of(node: &Node, id: &str, partition: &str) -> TestResult<String> {
    let flow = node.admin(&["FLOW.GET", id, "PARTITION", partition])?;
    let reference = flow["payload_ref"].as_str().ok_or("no payload_ref")?;
    Ok(reference.to_owned())
}

fn check_refused(command: &Value, answer: &Value) -> TestResult {
    let why = answer["error"]["message"].as_str().unwrap_or_default();
    if why.starts_with("NOPERM") {
        return Ok(());
    }
    Err(format!("{command}: {answer}").into())
}

#[test]
fn a_login_reads_the_flows_it_may_work_on() -> TestResult {
    let (node, login) = scene("issued-reads-flows")?;
    let get = |id: &str| {
        let payload = json!({ "id": id, "partition_key": "acme:1", "payload": true });
        typed("FLOW.GET", 0x0202, &payload)
    };
    let own = [get("mail-1"), get("mail-9")];
    let answers = all(&node, &login, &own)?;
    let [found, missing] = answers.as_slice() else {
        return Err(format!("{answers:?}").into());
    };
    assert_eq!(found["value"]["payload"], json!("mail-1"), "{found}");
    assert_eq!(
        (&missing["status"], &missing["value"]),
        (&json!("ok"), &Value::Null)
    );

    let others = text(
        "FLOW.GET pay-1 PARTITION acme:1
         FLOW.GET theirs PARTITION other:1
         FLOW.GET mail-1",
    );
    for (command, answer) in others.iter().zip(all(&node, &login, &others)?) {
        check_refused(command, &answer)?;
    }
    Ok(())
}

#[test]
fn a_login_reads_the_values_of_the_flows_it_may_work_on() -> TestResult {
    let (node, login) = scene("issued-reads-values")?;
    let own = payload_of(&node, "mail-1", "acme:1")?;
    let shared = |partition: &[&str]| -> TestResult<String> {
        let put = [&["FLOW.VALUE.PUT", "all"], partition].concat();
        let put = node.admin(&put)?;
        Ok(put["ref"].as_str().ok_or("no ref")?.to_owned())
    };
    let theirs = shared(&["PARTITION", "acme:1"])?;
    let gone = own.replace("mail-1", "mail-9");
    let mget = |refs: &[&str]| typed("FLOW.VALUE.MGET", 0x020C, &json!({ "refs": refs }));
    let read = mget(&[&own, &theirs, "no-reference"]);
    let answers = all(&node, &login, std::slice::from_ref(&read))?;
    let told = answers.first().ok_or("no answer")?;
    assert_eq!(told["value"], json!(["mail-1", "all", null]), "{told}");

    // Another type's, one of a Flow that is not there, whose type nobody
    // knows, another tenant's, one of a partition no Flow is in, and a value
    // kept under no partition: alone and among its own.
    let hidden = [
        gone,
        payload_of(&node, "pay-1", "acme:1")?,
        payload_of(&node, "theirs", "other:1")?,
        "f:{f:AAAAAAAAAAAAAAAAAAAAAA}:v:p:mail-1:1".to_owned(),
        shared(&[])?,
        "f:{fa:7}:v:p:mail-1:1".to_owned(),
    ];
    let reads: Vec<Value> = hidden
        .iter()
        .flat_map(|other| [mget(&[other]), mget(&[&own, other])])
        .collect();
    for (command, answer) in reads.iter().zip(all(&node, &login, &reads)?) {
        check_refused(command, &answer)?;
    }
    Ok(())
}

#[test]
fn a_login_stores_named_values_of_the_flows_it_may_work_on() -> TestResult {
    let (node, login) = scene("issued-named-values")?;
    let put = |owner: &str, partition: &str| {
        let payload = json!({
            "owner_flow_id": owner, "name": "ticket", "value": "seven",
            "partition_key": partition,
        });
        typed("FLOW.VALUE.PUT", 0x020B, &payload)
    };
    let own = [put("mail-1", "acme:1")];
    let answers = all(&node, &login, &own)?;
    let stored = answers.first().ok_or("no answer")?;
    assert_eq!(stored["value"]["version"], json!(1), "{stored}");

    let others = [put("pay-1", "acme:1"), put("theirs", "other:1")];
    for (command, answer) in others.iter().zip(all(&node, &login, &others)?) {
        check_refused(command, &answer)?;
    }
    let pay = node.admin(&["FLOW.GET", "pay-1", "PARTITION", "acme:1"])?;
    assert_eq!(pay["version"], json!(1), "{pay}");
    Ok(())
}
