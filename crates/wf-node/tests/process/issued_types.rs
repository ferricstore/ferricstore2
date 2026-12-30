//! A temporary login of some Flow types (ADR-062) touches no Flow of
//! another, whichever command it sends.

use serde_json::{Value, json};

use super::TestResult;
use super::http::post;
use super::issued::Login;
use super::logins::{Node, basic};

/// What `user` is answered for each of `commands`, over HTTP.
pub(super) fn all(node: &Node, user: &Login, commands: &[Value]) -> TestResult<Vec<Value>> {
    let body = json!({ "commands": commands }).to_string();
    let (status, answer) = post(node.http, Some(&basic(&user.name, &user.password)), &body)?;
    if status != 200 {
        return Err(format!("{status}: {answer}").into());
    }
    let answer: Value = serde_json::from_str(&answer)?;
    Ok(answer["results"].as_array().ok_or("no results")?.clone())
}

/// Commands in the text form, one a line.
pub(super) fn text(lines: &str) -> Vec<Value> {
    lines
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(|line| line.split_ascii_whitespace().collect())
        .collect()
}

/// A command in the typed form.
pub(super) fn typed(name: &str, opcode: u16, payload: &Value) -> Value {
    json!({ "command": name, "opcode": opcode, "payload": payload })
}

/// Commands on Flow `pay-1`, which has no lease, or on type `pay`, each of
/// which a login of another type must be refused.
fn aimed_at_pay() -> Vec<Value> {
    let mut commands = text(
        "FLOW.CREATE new-1 TYPE pay PARTITION acme:1
         FLOW.CREATE_MANY acme:1 TYPE pay ITEMS new-2 x
         FLOW.CLAIM_DUE pay WORKER w PARTITION acme:1
         FLOW.RECLAIM pay WORKER w PARTITION acme:1
         FLOW.POLICY.SET pay MAX_RETRIES 0
         FLOW.POLICY.GET pay
         FLOW.CANCEL pay-1 FENCING 0 PARTITION acme:1
         FLOW.CANCEL_MANY acme:1 ITEMS pay-1 0
         FLOW.TRANSITION pay-1 queued b FENCING 0 PARTITION acme:1
         FLOW.TRANSITION_MANY acme:1 queued b ITEMS pay-1 0 -
         FLOW.SPAWN_CHILDREN pay-1 PARTITION acme:1 GROUP g FENCING 0 FROM_STATE queued \
             WAIT_STATE w WAIT all SUCCESS s FAILURE f ITEMS child mail x
         FLOW.GET pay-1 PARTITION acme:1
         FLOW.HISTORY pay-1 PARTITION acme:1
         FLOW.SIGNAL pay-1 SIGNAL s PARTITION acme:1
         FLOW.REWIND pay-1 TO_EVENT 1-1 PARTITION acme:1
         FLOW.FORK pay-1 TO_EVENT 1-1 GROUP g ARM a PARTITION acme:1
         FLOW.INFO pay PARTITION acme:1
         FLOW.WORKERS acme:pay
         FLOW.STATS pay PARTITION acme:1
         FLOW.ATTRIBUTES pay PARTITION acme:1
         FLOW.ATTRIBUTE_VALUES pay a PARTITION acme:1
         FLOW.QUERY FQL1 any
         FLOW.SCHEDULE.LIST
         FLOW.RETENTION_CLEANUP
         FLOW.GOVERNANCE.OVERVIEW",
    );
    commands.push(typed(
        "FLOW.START_AND_CLAIM",
        547,
        &json!({ "id": "new-3", "type": "pay", "initial_state": "a", "worker": "w",
                 "partition_key": "acme:1" }),
    ));
    commands.push(typed(
        "FLOW.RUN_STEPS_MANY",
        548,
        &json!({ "type": "pay", "worker": "w", "states": ["a"], "result": "ok",
                 "items": [{ "id": "new-4", "partition_key": "acme:1" }] }),
    ));
    commands
}

/// A node, a login of type `mail` with every Flow command and every key,
/// and a Flow of `mail` and of `pay`.
fn scene(tag: &str) -> TestResult<(Node, Login)> {
    let node = Node::start(tag)?;
    let words = ["ACL", "ISSUE", "TTL", "600", "TYPE", "mail", "~*", "+@flow"];
    let login = Login::of(&node.run(None, &words)?)?;
    for (id, flow_type) in [("pay-1", "pay"), ("mail-1", "mail")] {
        node.admin(&["FLOW.CREATE", id, "TYPE", flow_type, "PARTITION", "acme:1"])?;
    }
    Ok((node, login))
}

/// Refuses that anything happened to `pay-1`.
fn check_untouched(node: &Node) -> TestResult {
    let pay = node.admin(&["FLOW.GET", "pay-1", "PARTITION", "acme:1"])?;
    let is = (&pay["state"], &pay["version"]);
    assert_eq!(is, (&json!("queued"), &json!(1)));
    Ok(())
}

#[test]
fn a_login_of_one_type_does_nothing_to_another() -> TestResult {
    let (node, login) = scene("issued-other-type")?;
    let commands = aimed_at_pay();
    for (command, answer) in commands.iter().zip(all(&node, &login, &commands)?) {
        let why = answer["error"]["message"].as_str().unwrap_or_default();
        assert!(why.starts_with("NOPERM"), "{command}: {answer}");
    }
    // A lease it made up is none.
    let forged = text(
        "FLOW.COMPLETE pay-1 w:1:1 FENCING 1 PARTITION acme:1
         FLOW.FAIL pay-1 w:1:1 FENCING 0 PARTITION acme:1
         FLOW.TRANSITION pay-1 queued b LEASE_TOKEN w:1:1 FENCING 0 PARTITION acme:1
         FLOW.CANCEL pay-1 LEASE_TOKEN w:1:1 FENCING 0 PARTITION acme:1
         FLOW.TRANSITION_MANY acme:1 queued b ITEMS pay-1 0 w:1:1",
    );
    let answers = all(&node, &login, &forged)?;
    for (command, answer) in forged.iter().zip(answers) {
        let refused = answer["status"] == "error" || answer["value"][0].to_string().contains("ERR");
        assert!(refused, "{command}: {answer}");
    }
    check_untouched(&node)?;
    for id in ["new-1", "new-2", "new-3", "new-4", "child"] {
        let flow = node.admin(&["FLOW.GET", id, "PARTITION", "acme:1"])?;
        assert_eq!(flow, Value::Null, "{id}");
    }
    Ok(())
}

/// Its own type it creates and claims, and works on under the lease.
#[test]
fn a_login_of_one_type_works_on_it() -> TestResult {
    let (node, login) = scene("issued-own-type")?;
    let made = text(
        "FLOW.CREATE mail-2 TYPE mail PARTITION acme:1
         FLOW.CREATE_MANY acme:1 TYPE mail ITEMS mail-3 x
         FLOW.CLAIM_DUE mail WORKER w PARTITION acme:1 LIMIT 9 RETURN jobs",
    );
    let answers = all(&node, &login, &made)?;
    for (command, answer) in made.iter().zip(&answers) {
        assert_eq!(answer["status"], "ok", "{command}: {answer}");
    }
    let jobs = answers
        .last()
        .and_then(|answer| answer["value"].as_array())
        .ok_or("no jobs")?;
    let [one, two, three] = jobs.as_slice() else {
        return Err(format!("{jobs:?}").into());
    };
    let held = |job: &Value| {
        let field = |name: &str| job[name].as_str().unwrap_or_default().to_owned();
        format!(
            "{} {} FENCING 1 PARTITION acme:1",
            field("id"),
            field("lease_token")
        )
    };
    let mut work = text(&format!(
        "FLOW.EXTEND_LEASE {}
         FLOW.VALUE.PUT shared PARTITION acme:1
         FLOW.WORKER_HEARTBEAT acme:mail w PARTITIONS 1 acme:1
         FLOW.WORKER_LEAVE acme:mail w
         FLOW.COMPLETE {}
         FLOW.RELEASE {}",
        held(one),
        held(two),
        held(three)
    ));
    work.push(typed(
        "FLOW.EFFECT.RESERVE",
        576,
        &json!({ "id": one["id"], "partition_key": "acme:1", "lease_token": one["lease_token"],
                 "fencing_token": 1, "effect_key": "e", "effect_type": "post",
                 "operation_digest": "d", "idempotency_key": "i" }),
    ));
    for (command, answer) in work.iter().zip(all(&node, &login, &work)?) {
        assert_eq!(answer["status"], "ok", "{command}: {answer}");
    }
    check_untouched(&node)
}
