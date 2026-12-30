//! Precompiled per-user authorization state cached on [`super::Session`]
//! (ADR-030): answers command and key-rule checks without locking `Users`,
//! traversing `BTreeMap`/`BTreeSet`, or reading the wall clock on non-expiring
//! sessions.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::keys::READS;
use super::touched::{Acts, Touched};
use super::user::User;
use super::users::Refusal;

/// Hot FSNP, Flow, ACL, Cluster, and Connection commands mapped to bits `0..117`
/// of a `u128` mask so command checks execute in O(1) without `BTreeSet` lookup.
const HOT_COMMANDS: &[&str] = &[
    "ACL",
    "ACL.CAT",
    "ACL.DELUSER",
    "ACL.GETUSER",
    "ACL.ISSUE",
    "ACL.LIST",
    "ACL.LOAD",
    "ACL.LOG",
    "ACL.SAVE",
    "ACL.SETUSER",
    "ACL.WHOAMI",
    "AUTH",
    "CLIENT.CACHING",
    "CLIENT.GETNAME",
    "CLIENT.GETREDIR",
    "CLIENT.ID",
    "CLIENT.INFO",
    "CLIENT.KILL",
    "CLIENT.LIST",
    "CLIENT.NO-EVICT",
    "CLIENT.NO-TOUCH",
    "CLIENT.PAUSE",
    "CLIENT.SETNAME",
    "CLIENT.TRACKING",
    "CLIENT.TRACKINGINFO",
    "CLIENT.UNPAUSE",
    "CLUSTER.DEMOTE",
    "CLUSTER.FAILOVER",
    "CLUSTER.HEALTH",
    "CLUSTER.JOIN",
    "CLUSTER.KEYSLOT",
    "CLUSTER.LEAVE",
    "CLUSTER.PROMOTE",
    "CLUSTER.ROLE",
    "CLUSTER.SLOTS",
    "CLUSTER.STATS",
    "CLUSTER.STATUS",
    "COMMAND",
    "FLOW.APPROVAL.APPROVE",
    "FLOW.APPROVAL.GET",
    "FLOW.APPROVAL.LIST",
    "FLOW.APPROVAL.REJECT",
    "FLOW.APPROVAL.REQUEST",
    "FLOW.ATTRIBUTES",
    "FLOW.ATTRIBUTE_VALUES",
    "FLOW.BUDGET.COMMIT",
    "FLOW.BUDGET.GET",
    "FLOW.BUDGET.LIST",
    "FLOW.BUDGET.RELEASE",
    "FLOW.BUDGET.RESERVE",
    "FLOW.CANCEL",
    "FLOW.CANCEL_MANY",
    "FLOW.CIRCUIT.CLOSE",
    "FLOW.CIRCUIT.GET",
    "FLOW.CIRCUIT.OPEN",
    "FLOW.CLAIM_DUE",
    "FLOW.COMPLETE",
    "FLOW.COMPLETE_AND_CLAIM",
    "FLOW.COMPLETE_MANY",
    "FLOW.CREATE",
    "FLOW.CREATE_MANY",
    "FLOW.EFFECT.COMPENSATE",
    "FLOW.EFFECT.CONFIRM",
    "FLOW.EFFECT.FAIL",
    "FLOW.EFFECT.GET",
    "FLOW.EFFECT.RESERVE",
    "FLOW.EXTEND_LEASE",
    "FLOW.FAIL",
    "FLOW.FAIL_MANY",
    "FLOW.FORK",
    "FLOW.FORK.CANCEL",
    "FLOW.FORK.GET",
    "FLOW.GET",
    "FLOW.GOVERNANCE.LEDGER",
    "FLOW.GOVERNANCE.OVERVIEW",
    "FLOW.HISTORY",
    "FLOW.INFO",
    "FLOW.LIMIT.GET",
    "FLOW.LIMIT.LEASE",
    "FLOW.LIMIT.LIST",
    "FLOW.LIMIT.RELEASE",
    "FLOW.LIMIT.SPEND",
    "FLOW.POLICY.GET",
    "FLOW.POLICY.SET",
    "FLOW.PUSH.CREDIT",
    "FLOW.PUSH.SUBSCRIBE",
    "FLOW.PUSH.UNSUBSCRIBE",
    "FLOW.QUERY",
    "FLOW.QUERY.EXPLAIN",
    "FLOW.RECLAIM",
    "FLOW.RETENTION_CLEANUP",
    "FLOW.RETRY",
    "FLOW.RETRY_MANY",
    "FLOW.REWIND",
    "FLOW.RUN_STEPS_MANY",
    "FLOW.SCHEDULE.CREATE",
    "FLOW.SCHEDULE.DELETE",
    "FLOW.SCHEDULE.FIRE",
    "FLOW.SCHEDULE.FIRE_DUE",
    "FLOW.SCHEDULE.GET",
    "FLOW.SCHEDULE.LIST",
    "FLOW.SCHEDULE.PAUSE",
    "FLOW.SCHEDULE.RESUME",
    "FLOW.SIGNAL",
    "FLOW.SPAWN_CHILDREN",
    "FLOW.START_AND_CLAIM",
    "FLOW.STATS",
    "FLOW.STEP_CONTINUE",
    "FLOW.TRANSITION",
    "FLOW.TRANSITION_MANY",
    "FLOW.VALUE.MGET",
    "FLOW.VALUE.PUT",
    "HELLO",
    "INFO",
    "PING",
    "QUIT",
    "SHARDS",
];

fn hot_command_bit(command: &str) -> Option<u32> {
    HOT_COMMANDS
        .binary_search(&command)
        .ok()
        .and_then(|idx| u32::try_from(idx).ok())
}

const FLAG_ENABLED: u8 = 1 << 0;
const FLAG_ALL_COMMANDS: u8 = 1 << 1;
const FLAG_READ_ALL_KEYS: u8 = 1 << 2;
const FLAG_WRITE_ALL_KEYS: u8 = 1 << 3;

fn build_hot_mask(user: &User) -> u128 {
    let mut mask = 0_u128;
    for (idx, &cmd) in HOT_COMMANDS.iter().enumerate() {
        let Ok(bit) = u32::try_from(idx) else {
            continue;
        };
        if bit < 128 && user.allows(cmd) {
            mask |= 1_u128 << bit;
        }
    }
    mask
}

/// The command whose permission decides whether `command` may run, for a
/// command added since a release that members may still run. It has no name of
/// its own in the users' rules: a user kept before it does not deny it, and
/// that release refuses a user whose rules name it (ADR-047).
fn permitted_as(command: &str) -> &str {
    match command {
        "CLUSTER.UPGRADE" => "CLUSTER.PROMOTE",
        "FLOW.RELEASE" => "FLOW.RETRY",
        "FLOW.RELEASE_MANY" => "FLOW.RETRY_MANY",
        _ => command,
    }
}

/// Precompiled immutable authorization view of one catalog user entry.
#[derive(Debug)]
pub(super) struct CompiledUser {
    pub(super) users_id: u64,
    pub(super) revision: u64,
    /// When the user expires. A renewed login shares it with the sessions
    /// signed in as it (ADR-062), so they go on without looking it up again.
    ends: Option<Arc<AtomicU64>>,
    hot_allowed: u128,
    flags: u8,
    user: User,
}

impl CompiledUser {
    pub(super) fn new(users_id: u64, revision: u64, user: User) -> Self {
        let all_unrestricted = user.is_all_unrestricted();
        let hot_allowed = if all_unrestricted {
            0
        } else {
            build_hot_mask(&user)
        };
        let (read_all_keys, write_all_keys) = user.keys_ref().wildcard_flags();
        let mut flags = 0_u8;
        if user.enabled() {
            flags |= FLAG_ENABLED;
        }
        if all_unrestricted {
            flags |= FLAG_ALL_COMMANDS;
        }
        if read_all_keys {
            flags |= FLAG_READ_ALL_KEYS;
        }
        if write_all_keys {
            flags |= FLAG_WRITE_ALL_KEYS;
        }
        Self {
            users_id,
            revision,
            ends: user.expires_at_ms().map(|at| Arc::new(AtomicU64::new(at))),
            hot_allowed,
            flags,
            user,
        }
    }

    /// The same login as `user` has it now, its end told to the sessions
    /// that hold this one (ADR-062).
    pub(super) fn renewed(&self, user: User) -> Self {
        let mut renewed = Self::new(self.users_id, self.revision, user);
        if let (Some(ends), Some(at)) = (&self.ends, renewed.expires_at_ms()) {
            ends.store(at, Ordering::Release);
            renewed.ends = Some(Arc::clone(ends));
        }
        renewed
    }

    pub(super) const fn enabled(&self) -> bool {
        (self.flags & FLAG_ENABLED) != 0
    }

    pub(super) fn allows(&self, command: &str) -> bool {
        if (self.flags & FLAG_ALL_COMMANDS) != 0 {
            return true;
        }
        let command = permitted_as(command);
        if let Some(bit) = hot_command_bit(command) {
            return (self.hot_allowed & (1_u128 << bit)) != 0;
        }
        self.user.allows(command)
    }

    pub(super) const fn user(&self) -> &User {
        &self.user
    }

    /// Whether some key or type is not its to read.
    pub(super) fn limits_reads(&self) -> bool {
        (self.flags & FLAG_READ_ALL_KEYS) == 0 || !self.user.types().is_empty()
    }

    pub(super) fn expires_at_ms(&self) -> Option<u64> {
        self.ends.as_ref().map(|at| at.load(Ordering::Acquire))
    }

    /// Whether the user may run `command` on what it `touched`: each key
    /// within its patterns, and for a login of some types each Flow of one
    /// of them or under its lease (ADR-062).
    pub(super) fn check_touched(
        &self,
        command: &str,
        touched: &dyn Touched,
    ) -> Result<(), Refusal> {
        let read_all = (self.flags & FLAG_READ_ALL_KEYS) != 0;
        let write_all = (self.flags & FLAG_WRITE_ALL_KEYS) != 0;
        let (keys, flags) = (self.user.keys_ref(), (read_all, write_all));
        keys.check_visit_with_flags(command, flags, &mut |emit| touched.keys(emit))?;
        // To attach a value is to read it, whatever the command does.
        keys.check_visit_with_flags(READS, flags, &mut |emit| touched.attached(emit))?;
        let types = self.user.types();
        if types.is_empty() {
            return Ok(());
        }
        touched.acts(&mut |acts| match acts {
            Acts::UnderLease | Acts::AtShard => Ok(()),
            Acts::OnType(flow_type) if types.iter().any(|own| own == flow_type) => Ok(()),
            Acts::OnType(flow_type) => Err(Refusal::NoPerm(format!(
                "NOPERM this login may not use Flows of type '{}'",
                String::from_utf8_lossy(flow_type)
            ))),
            Acts::Freely => Err(Refusal::untyped(command)),
        })
    }
}

#[cfg(test)]
mod tests {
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
}
