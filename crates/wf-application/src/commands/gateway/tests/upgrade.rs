//! `CLUSTER.UPGRADE` (ADR-047): members by the slot table's names, the
//! permission it needs, and what it refuses.

use std::sync::mpsc;

use crate::authorization::{AccessService, Refusal, Session, SignedIn};
use crate::commands::flow::{FlowCommand, FlowService, Term, term};
use crate::commands::queue::{
    ClaimFlows, ClaimedFlow, Closed, CompleteFlow, CreateFlows, FormatLevels, HeldBack,
    ItemOutcome, QueueService, Reply, Route, ServiceError,
};

use super::super::{Caller, text};
use super::{Pair, Recorder, Scene, now, refusal, words};

/// A scene in a group led by member `leader`, whose second member reads up
/// to `second`.
fn grouped(leader: Option<u64>, second: Option<u16>) -> Scene {
    let mut scene = Scene::over(Recorder {
        second,
        route: Some(Route { leader, term: 1 }),
        ..Recorder::default()
    });
    scene.grouped = true;
    scene
}

fn status(next: Term, leader: Term, second: Term) -> Term {
    term::map(vec![
        ("active", Term::Int(1)),
        ("next", next),
        ("leader", leader),
        (
            "members",
            term::map(vec![
                ("ferricstore2-1", Term::Int(3)),
                ("ferricstore2-2", second),
            ]),
        ),
    ])
}

#[test]
fn a_group_is_raised_to_the_newest_level_once_every_member_reads_it() {
    let levels = |active, newest: &[(u64, Option<u16>)]| FormatLevels {
        active,
        newest: newest.iter().copied().collect(),
    };
    assert_eq!(levels(1, &[(1, Some(3)), (2, Some(3))]).target(), Ok(3));
    assert_eq!(
        levels(1, &[(1, Some(1)), (2, Some(3)), (3, Some(2))]).target(),
        Err(HeldBack::Older(vec![1, 3]))
    );
    assert_eq!(
        levels(3, &[(1, Some(3)), (2, Some(2))]).target(),
        Ok(3),
        "raised already"
    );
    assert_eq!(
        levels(1, &[(1, None), (2, Some(2)), (3, None)]).target(),
        Err(HeldBack::Silent(vec![1, 3])),
        "silence is not consent"
    );
}

#[test]
fn status_names_each_member_and_the_level_it_reads() {
    assert_eq!(
        grouped(Some(1), Some(3)).text("cluster.upgrade", &words(&["status"])),
        Ok(status(
            Term::Int(3),
            Term::text("ferricstore2-1"),
            Term::Int(3)
        ))
    );
    assert_eq!(
        grouped(Some(1), Some(2)).text("CLUSTER.UPGRADE", &words(&["STATUS"])),
        Ok(status(
            Term::Nil,
            Term::text("ferricstore2-1"),
            Term::Int(2)
        )),
        "a member on an older release leaves no next level"
    );
    assert_eq!(
        grouped(None, None).text("CLUSTER.UPGRADE", &words(&["STATUS"])),
        Ok(status(Term::Nil, Term::Nil, Term::Nil)),
        "nor does a silent one"
    );
}

#[test]
fn finalize_answers_the_level_and_names_the_leader_when_another_leads() {
    let scene = grouped(Some(1), Some(3));
    assert_eq!(
        scene.text("CLUSTER.UPGRADE", &words(&["finalize"])),
        Ok(Term::Int(3))
    );
    assert_eq!(scene.node.seen().raised, 1);
    assert_eq!(
        refusal(grouped(Some(2), Some(3)).text("CLUSTER.UPGRADE", &words(&["FINALIZE"]))),
        "ERR the group's leader raises the format level; send CLUSTER.UPGRADE FINALIZE to \
         ferricstore2-2"
    );
    assert_eq!(
        grouped(None, Some(3)).text("CLUSTER.UPGRADE", &words(&["FINALIZE"])),
        Err(ServiceError::Reroute),
        "no leader is known"
    );
}

/// A script that looks for an error alone must not take the upgrade for done.
#[test]
fn finalize_is_refused_by_name_while_a_member_is_older_or_silent() {
    for (second, why) in [
        (
            Some(2),
            "every member must run the new release; an older one runs on ferricstore2-2",
        ),
        (None, "every member must run; no answer from ferricstore2-2"),
    ] {
        assert_eq!(
            refusal(grouped(Some(1), second).text("CLUSTER.UPGRADE", &words(&["FINALIZE"]))),
            format!("ERR the format level is not raised: {why}")
        );
    }
}

/// The users' rules decide it by the permission of a role change
/// (`authorization/compiled.rs`).
#[test]
fn a_user_without_its_permission_runs_neither_form() {
    let mut scene = Scene::over(Recorder {
        denied: Some("CLUSTER.UPGRADE"),
        ..Recorder::default()
    });
    scene.grouped = true;
    for sub in ["STATUS", "FINALIZE"] {
        assert!(matches!(
            scene.text("CLUSTER.UPGRADE", &words(&[sub])),
            Err(ServiceError::NoPerm(_))
        ));
    }
    let seen = scene.node.seen();
    assert_eq!(seen.checked, ["CLUSTER.UPGRADE", "CLUSTER.UPGRADE"]);
    assert_eq!(seen.raised, 0);
}

#[test]
fn it_refuses_what_it_does_not_name_and_a_node_without_a_group() {
    let scene = grouped(Some(1), Some(2));
    for args in [&[][..], &["STATUS", "x"], &["LOWER"]] {
        assert_eq!(
            refusal(scene.text("CLUSTER.UPGRADE", &words(args))),
            "ERR CLUSTER.UPGRADE takes STATUS or FINALIZE",
            "{args:?}"
        );
    }
    for sub in ["STATUS", "FINALIZE"] {
        assert_eq!(
            refusal(Scene::new().text("CLUSTER.UPGRADE", &words(&[sub]))),
            "ERR this node is not in a group"
        );
    }
    assert_eq!(scene.node.seen().raised, 0);
}

/// Simulates a leader (member 1) that steps down while `FINALIZE` is in
/// flight: `route()` still named member 1 before `finalize_upgrade` ran, while
/// `finalize_upgrade` reports `HeldBack::NotLeader(after)` sampled at failure.
struct StepDown {
    after: Option<u64>,
}

impl QueueService for StepDown {
    fn create(&self, _request: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }

    fn claim(&self, _request: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
        reply(Ok(Vec::new()));
    }

    fn complete(&self, _completions: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }

    fn route(&self) -> Option<Route> {
        Some(Route {
            leader: Some(1),
            term: 1,
        })
    }

    fn finalize_upgrade(&self, reply: Reply<Result<u16, HeldBack>>) {
        reply(Ok(Err(HeldBack::NotLeader(self.after))));
    }
}

impl FlowService for StepDown {
    fn execute(&self, _command: FlowCommand, reply: Reply<Term>) {
        reply(Ok(Term::text("OK")));
    }
}

impl AccessService for StepDown {
    fn check(&self, _session: &Session, _command: &str) -> Result<(), Refusal> {
        Ok(())
    }

    fn acl(&self, _caller: &SignedIn, _args: Vec<Vec<u8>>, reply: Reply<Term>) {
        reply(Ok(Term::text("acl")));
    }
}

fn run_stepdown(after: Option<u64>) -> Result<Term, ServiceError> {
    let service = StepDown { after };
    let session = Session::default();
    let closed = Closed::new();
    let caller = Caller {
        service: &service,
        session: &session,
        members: &Pair,
        health: true,
        client_clock: false,
        closed: &closed,
        now_ms: now,
    };
    let (tx, rx) = mpsc::channel();
    text(
        &caller,
        b"CLUSTER.UPGRADE",
        &words(&["FINALIZE"]),
        Box::new(move |outcome| {
            let _sent = tx.send(outcome);
        }),
    );
    rx.try_recv().unwrap_or(Err(ServiceError::Unavailable))
}

/// Stepping down during `FINALIZE` must never redirect the operator back to
/// the node that just stepped down, even though `route()` named it before the
/// call started.
#[test]
fn stepdown_during_finalize_never_redirects_to_self() {
    assert_eq!(
        run_stepdown(None),
        Err(ServiceError::Reroute),
        "unknown leader after stepdown returns Reroute, never self"
    );
    assert_eq!(
        refusal(run_stepdown(Some(2))),
        "ERR the group's leader raises the format level; send CLUSTER.UPGRADE FINALIZE to \
         ferricstore2-2",
        "known new leader after stepdown names the new leader"
    );
}
