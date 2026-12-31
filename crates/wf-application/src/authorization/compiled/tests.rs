//! What a compiled user allows is what its rules allow.

use super::super::categories::CATEGORIES;
use super::super::rules::parse_rule;
use super::*;

fn verify_case(rules_text: &[&str]) -> Result<(), String> {
    let mut user = User::new();
    let rules = rules_text
        .iter()
        .map(|r| parse_rule(r.as_bytes()))
        .collect::<Result<Vec<_>, _>>()?;
    user.apply(&rules)?;
    let compiled = CompiledUser::new(1, 1, user.clone());
    let all_cmds = CATEGORIES
        .iter()
        .flat_map(|(_, cmds)| cmds.split(' '))
        .chain(["UNKNOWN.CMD", "FLOW.GET", "ACL.WHOAMI"]);
    for cmd in all_cmds {
        if compiled.allows(cmd) != user.allows(cmd) {
            return Err(format!("mismatch for {cmd} under {rules_text:?}"));
        }
    }
    Ok(())
}

#[test]
fn hot_commands_table_is_strictly_sorted_and_fits_in_u128() {
    assert!(HOT_COMMANDS.len() <= 128);
    for pair in HOT_COMMANDS.windows(2) {
        assert!(pair[0] < pair[1], "unsorted: {pair:?}");
    }
}

/// Users kept by an earlier release never name these (ADR-047), so the
/// command they stand beside decides, for every transport.
#[test]
fn a_command_an_earlier_release_did_not_know_needs_a_permission_it_did() -> Result<(), String> {
    for (command, permission) in [
        ("CLUSTER.UPGRADE", "cluster.promote"),
        ("FLOW.RELEASE", "flow.retry"),
        ("FLOW.RELEASE_MANY", "flow.retry_many"),
        ("FLOW.WORKER_HEARTBEAT", "flow.claim_due"),
        ("FLOW.WORKER_LEAVE", "flow.claim_due"),
        ("FLOW.WORKERS", "flow.info"),
        ("FLOW.ARCHIVE.STATUS", "flow.info"),
        ("FLOW.ARCHIVE.GET", "flow.get"),
        ("FLOW.ARCHIVE.LIST", "flow.query"),
        ("FLOW.ARCHIVE.RESTORE", "flow.create"),
        ("FLOW.ARCHIVE.ERASE", "flushall"),
    ] {
        for (rules, allowed) in [
            (["-@all".to_owned(), format!("+{permission}")], true),
            (["+@all".to_owned(), format!("-{permission}")], false),
        ] {
            let mut user = User::new();
            let rules = rules
                .iter()
                .map(|rule| parse_rule(rule.as_bytes()))
                .collect::<Result<Vec<_>, _>>()?;
            user.apply(&rules)?;
            let compiled = CompiledUser::new(1, 1, user);
            assert_eq!(compiled.allows(command), allowed, "{command} {permission}");
        }
    }
    Ok(())
}

#[test]
fn restricted_user_with_flow_retry_allows_flow_release_via_hot_bitmask() -> Result<(), String> {
    let mut user = User::new();
    let rules = ["on", "-@all", "+flow.retry"]
        .iter()
        .map(|rule| parse_rule(rule.as_bytes()))
        .collect::<Result<Vec<_>, _>>()?;
    user.apply(&rules)?;
    let compiled = CompiledUser::new(1, 1, user);
    assert_eq!(compiled.flags & FLAG_ALL_COMMANDS, 0);
    for cmd in ["CLUSTER.UPGRADE", "FLOW.RELEASE", "FLOW.RELEASE_MANY"] {
        assert!(hot_command_bit(permitted_as(cmd)).is_some(), "{cmd}");
    }
    assert!(compiled.allows("FLOW.RELEASE"));
    assert!(!compiled.allows("FLOW.RELEASE_MANY"));
    assert!(!compiled.allows("CLUSTER.UPGRADE"));
    Ok(())
}

#[test]
fn compiled_user_matches_user_allows_across_all_categories() -> Result<(), String> {
    let cases: &[&[&str]] = &[
        &["on", "+@all"],
        &["on", "+@all", "-flow.policy.set", "-ping"],
        &["on", "-@all", "+@flow", "-flow.create", "+ping"],
        &["on", "-@all", "+flow.get", "+get", "+set"],
        &["on", "-@all"],
    ];
    for rules_text in cases {
        verify_case(rules_text)?;
    }
    Ok(())
}
