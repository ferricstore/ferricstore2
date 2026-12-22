//! Which members a fault strikes (ADR-045, step 5): one, or, for a fault on
//! a majority, two or all three, never one twice; and what each kind of
//! group draws its faults from.

use crate::faults::{Fault, struck, table};
use crate::group::MEMBERS;

#[test]
fn a_fault_on_one_member_strikes_the_leader_when_it_chases_one_else_the_member_drawn() {
    assert_eq!(struck(Fault::Kill, Some(1), true, 2), [1]);
    assert_eq!(struck(Fault::Pause, Some(1), false, 2), [2]);
    assert_eq!(struck(Fault::Wipe, None, true, 0), [0]);
}

#[test]
fn a_fault_on_a_majority_strikes_the_leader_and_another_or_both_followers() {
    // Chasing: the leader and the member drawn, or the next one when the
    // member drawn is the leader.
    assert_eq!(struck(Fault::KillTwo, Some(1), true, 0), [0, 1]);
    assert_eq!(struck(Fault::PauseTwo, Some(1), true, 1), [1, 2]);
    assert_eq!(struck(Fault::CutTwo, Some(2), true, 2), [0, 2]);
    // Not chasing: both followers.
    assert_eq!(struck(Fault::KillTwo, Some(1), false, 1), [0, 2]);
    // No leader: all but the member drawn.
    assert_eq!(struck(Fault::PauseTwo, None, true, 2), [0, 1]);
    // A kill of all strikes every member, whoever leads.
    assert_eq!(struck(Fault::KillAll, Some(1), true, 2), [0, 1, 2]);
    assert_eq!(struck(Fault::KillAll, None, false, 0), [0, 1, 2]);
    for leader in [None, Some(0), Some(1), Some(2)] {
        for chase in [false, true] {
            for other in 0..MEMBERS {
                let members = struck(Fault::KillTwo, leader, chase, other);
                assert_eq!(members.len(), 2, "{leader:?} {chase} {other}: {members:?}");
                assert!(
                    members.windows(2).all(|pair| pair.first() < pair.last()),
                    "{members:?}"
                );
                assert!(members.iter().all(|&member| member < MEMBERS));
            }
        }
    }
}

#[test]
fn two_members_parted_are_the_leader_and_another_or_both_followers_and_leave_a_majority() {
    assert_eq!(struck(Fault::Part, Some(1), true, 0), [0, 1]);
    assert_eq!(struck(Fault::Part, Some(1), true, 1), [1, 2]);
    assert_eq!(struck(Fault::Part, Some(1), false, 1), [0, 2]);
    assert_eq!(struck(Fault::Part, None, false, 2), [0, 1]);
    assert_eq!(struck(Fault::Deafen, Some(1), true, 2), [1]);
    assert_eq!(struck(Fault::Mute, Some(1), false, 2), [2]);
    for partial in [Fault::Part, Fault::Deafen, Fault::Mute] {
        assert!(!partial.majority(), "{partial:?}");
    }
}

#[test]
fn a_power_cut_strikes_one_member_as_a_kill_does_or_all_three() {
    assert_eq!(struck(Fault::Power, Some(1), true, 2), [1]);
    assert_eq!(struck(Fault::Power, Some(1), false, 2), [2]);
    assert!(!Fault::Power.majority());
    assert_eq!(struck(Fault::PowerAll, Some(1), true, 2), [0, 1, 2]);
    assert_eq!(struck(Fault::PowerAll, None, false, 0), [0, 1, 2]);
    assert!(Fault::PowerAll.majority());
}

#[test]
fn a_group_of_processes_is_only_killed_paused_or_wiped_and_both_kinds_strike_majorities() {
    let processes = table(false);
    for fault in processes {
        assert!(
            !matches!(
                fault,
                Fault::Cut
                    | Fault::Part
                    | Fault::Deafen
                    | Fault::Mute
                    | Fault::Shift
                    | Fault::CutTwo
                    | Fault::Power
                    | Fault::PowerAll
            ),
            "{processes:?}"
        );
    }
    for fault in [
        Fault::Kill,
        Fault::Pause,
        Fault::Wipe,
        Fault::KillTwo,
        Fault::PauseTwo,
        Fault::KillAll,
    ] {
        assert!(processes.contains(&fault), "no {fault:?} in {processes:?}");
    }
    let containers = table(true);
    for fault in [
        Fault::Kill,
        Fault::Pause,
        Fault::Wipe,
        Fault::Cut,
        Fault::Part,
        Fault::Deafen,
        Fault::Mute,
        Fault::Shift,
        Fault::KillTwo,
        Fault::PauseTwo,
        Fault::CutTwo,
        Fault::KillAll,
        Fault::Power,
        Fault::PowerAll,
    ] {
        assert!(
            containers.contains(&fault),
            "no {fault:?} in {containers:?}"
        );
    }
    let majorities = containers.iter().filter(|fault| fault.majority()).count();
    assert!(
        majorities.saturating_mul(3) <= containers.len(),
        "{containers:?}"
    );
}
