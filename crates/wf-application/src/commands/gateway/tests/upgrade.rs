//! `CLUSTER.UPGRADE` (ADR-047): members by the slot table's names, the
//! permission it needs, and what it refuses.

use crate::commands::flow::{Term, term};
use crate::commands::queue::{FormatLevels, Route, ServiceError};

use super::{Recorder, Scene, refusal, words};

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
fn a_group_can_be_raised_to_the_newest_level_every_member_reads() {
    let levels = |active, newest: &[(u64, Option<u16>)]| FormatLevels {
        active,
        newest: newest.iter().copied().collect(),
    };
    assert_eq!(levels(1, &[(1, Some(3)), (2, Some(2))]).common(), Ok(2));
    assert_eq!(levels(3, &[(1, Some(3)), (2, Some(2))]).common(), Ok(3));
    assert_eq!(
        levels(1, &[(1, None), (2, Some(2)), (3, None)]).common(),
        Err(vec![1, 3]),
        "silence is not consent"
    );
}

#[test]
fn status_names_each_member_and_the_level_it_reads() {
    assert_eq!(
        grouped(Some(1), Some(2)).text("cluster.upgrade", &words(&["status"])),
        Ok(status(
            Term::Int(2),
            Term::text("ferricstore2-1"),
            Term::Int(2)
        ))
    );
    assert_eq!(
        grouped(None, None).text("CLUSTER.UPGRADE", &words(&["STATUS"])),
        Ok(status(Term::Nil, Term::Nil, Term::Nil)),
        "a silent member leaves no next level"
    );
}

#[test]
fn finalize_answers_the_level_and_names_the_leader_when_another_leads() {
    let scene = grouped(Some(1), Some(2));
    assert_eq!(
        scene.text("CLUSTER.UPGRADE", &words(&["finalize"])),
        Ok(Term::Int(2))
    );
    assert_eq!(scene.node.seen().raised, 1);
    assert_eq!(
        refusal(grouped(Some(2), Some(2)).text("CLUSTER.UPGRADE", &words(&["FINALIZE"]))),
        "ERR the group's leader raises the format level; send CLUSTER.UPGRADE FINALIZE to \
         ferricstore2-2"
    );
    assert_eq!(
        grouped(None, Some(2)).text("CLUSTER.UPGRADE", &words(&["FINALIZE"])),
        Err(ServiceError::Reroute),
        "no leader is known"
    );
}

/// A user kept before this release denies `CLUSTER.PROMOTE`, never a name
/// that release did not know, so that permission decides.
#[test]
fn it_needs_the_permission_a_role_change_does() {
    let mut scene = Scene::over(Recorder {
        denied: Some("CLUSTER.PROMOTE"),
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
    assert_eq!(seen.checked, ["CLUSTER.PROMOTE", "CLUSTER.PROMOTE"]);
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
