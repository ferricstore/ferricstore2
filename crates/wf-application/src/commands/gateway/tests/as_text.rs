//! Commands sent as text: their name and arguments.

use crate::commands::flow::{FlowCommand, Term};
use crate::commands::queue::ServiceError;

use super::{Recorder, Scene, refusal, words};

#[test]
fn ping_answers_as_text_and_as_its_opcode() {
    let scene = Scene::new();
    assert_eq!(scene.text("ping", &[]), Ok(Term::text("PONG")));
    assert_eq!(scene.text("PING", &words(&["hi"])), Ok(Term::text("hi")));
    assert_eq!(
        refusal(scene.text("PING", &words(&["a", "b"]))),
        "ERR wrong number of arguments for 'ping' command"
    );
    assert_eq!(scene.typed("PING", vec![]), Ok(Term::text("PONG")));
    assert_eq!(
        scene.typed("PING", vec![("message", Term::text("hi"))]),
        Ok(Term::text("hi"))
    );
}

#[test]
fn a_command_that_is_not_a_flow_command_is_not_served() {
    let scene = Scene::new();
    assert_eq!(
        refusal(scene.text("set", &words(&["k", "v"]))),
        "ERR command set is not supported by this server"
    );
    assert_eq!(
        refusal(scene.typed("SET", vec![])),
        "ERR command SET is not supported by this server"
    );
    assert_eq!(scene.node.seen().executed, Vec::<FlowCommand>::new());
}

#[test]
fn a_telemetry_query_is_told_the_command_that_answers_it() {
    // The SDKs' deprecated `flowQuery` and `flowHistory` send these.
    let scene = Scene::new();
    let asked = |args: &[&str]| refusal(scene.text("ferricstore.telemetry", &words(args)));
    let refused = "ERR command ferricstore.telemetry is not supported by this server";
    assert_eq!(
        asked(&["flow_query", "TYPE", "order"]),
        format!("{refused}; use FLOW.QUERY")
    );
    assert_eq!(
        asked(&["FLOW_HISTORY", "order-1"]),
        format!("{refused}; use FLOW.HISTORY")
    );
    assert_eq!(asked(&["CLUSTER_INFO"]), refused);
    assert_eq!(asked(&[]), refused);
}

#[test]
fn capabilities_name_what_the_node_serves() {
    let scene = Scene::new();
    let answered = scene.text("ferricstore.capabilities", &[]);
    let health = answered.as_ref().ok().and_then(|map| map.get(b"health"));
    assert_eq!(health, Some(&Term::Bool(true)));
    let acl = answered
        .as_ref()
        .ok()
        .and_then(|map| map.get(b"acl_management"));
    assert_eq!(acl, Some(&Term::Bool(true)));
    assert_eq!(
        refusal(scene.text("FERRICSTORE.CAPABILITIES", &words(&["x"]))),
        "ERR wrong number of arguments for 'ferricstore.capabilities' command"
    );
}

#[test]
fn the_users_rules_come_before_the_command() {
    let scene = Scene::over(Recorder {
        denied: Some("FLOW.GET"),
        ..Recorder::default()
    });
    assert_eq!(
        scene.text("flow.get", &words(&["f1"])),
        Err(ServiceError::NoPerm("NOPERM no FLOW.GET".to_owned()))
    );
    assert_eq!(
        scene.typed("FLOW.GET", vec![("id", Term::text("f1"))]),
        Err(ServiceError::NoPerm("NOPERM no FLOW.GET".to_owned()))
    );
    assert_eq!(scene.node.seen().executed, Vec::<FlowCommand>::new());
    // `ACL` is checked by its subcommand where Elixir's categories name it.
    assert_eq!(
        scene.text("acl", &words(&["whoami"])),
        Ok(Term::text("acl"))
    );
    assert_eq!(scene.text("ACL", &words(&["users"])), Ok(Term::text("acl")));
    let seen = scene.node.seen();
    assert_eq!(seen.checked, ["FLOW.GET", "FLOW.GET", "ACL.WHOAMI", "ACL"]);
    assert_eq!(
        seen.acl,
        [
            (b"default".to_vec(), vec![b"whoami".to_vec()]),
            (b"default".to_vec(), vec![b"users".to_vec()]),
        ]
    );
}

/// One right issues, lists and revokes logins. A renewal is checked by its own
/// name, since a login may renew itself and do no other of them.
#[test]
fn a_renewal_is_checked_by_its_own_name() {
    let scene = Scene::new();
    for sub in ["issue", "ISSUED", "Revoke", "renew", "RENEW"] {
        assert_eq!(scene.text("ACL", &words(&[sub])), Ok(Term::text("acl")));
    }
    let issue = "ACL.ISSUE";
    let renew = "ACL.RENEW";
    assert_eq!(
        scene.node.seen().checked,
        [issue, issue, issue, renew, renew]
    );
}

/// An SDK's caller writes `TTL` as the number it is, so a whole number is
/// read as its digits.
#[test]
fn acl_arguments_are_words_or_whole_numbers() {
    let scene = Scene::new();
    let args = [Term::text("RENEW"), Term::text("TTL"), Term::Int(3_600)];
    assert_eq!(scene.text("ACL", &args), Ok(Term::text("acl")));
    assert_eq!(
        scene.node.seen().acl,
        [(
            b"default".to_vec(),
            vec![b"RENEW".to_vec(), b"TTL".to_vec(), b"3600".to_vec()]
        )]
    );
    assert_eq!(
        refusal(scene.text("ACL", &[Term::text("GETUSER"), Term::Bool(true)])),
        "ERR ACL arguments must be words or whole numbers"
    );
}

#[test]
fn a_text_command_and_its_typed_form_run_the_same_command() {
    let scene = Scene::new();
    assert_eq!(
        scene.text("flow.get", &words(&["f1"])),
        Ok(Term::text("OK"))
    );
    assert_eq!(
        scene.typed("FLOW.GET", vec![("id", Term::text("f1"))]),
        Ok(Term::text("OK"))
    );
    let seen = scene.node.seen();
    assert_eq!(seen.executed.len(), 2);
    assert_eq!(seen.executed.first(), seen.executed.get(1));
    assert!(matches!(seen.executed.first(), Some(FlowCommand::Get(_))));
}
