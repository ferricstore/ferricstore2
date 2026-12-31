//! Precompiled per-user authorization state cached on [`super::Session`]
//! (ADR-030): answers command and key-rule checks without locking `Users`,
//! traversing `BTreeMap`/`BTreeSet`, or reading the wall clock on non-expiring
//! sessions.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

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
        "FLOW.WORKER_HEARTBEAT" | "FLOW.WORKER_LEAVE" => "FLOW.CLAIM_DUE",
        "FLOW.WORKERS" | "FLOW.ARCHIVE.STATUS" => "FLOW.INFO",
        "FLOW.ARCHIVE.GET" => "FLOW.GET",
        "FLOW.ARCHIVE.LIST" => "FLOW.QUERY",
        "FLOW.ARCHIVE.RESTORE" => "FLOW.CREATE",
        // Who may take all there is away may take one: no worker's rules name it.
        "FLOW.ARCHIVE.ERASE" => "FLUSHALL",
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
    /// Whether the view has another user under this name or none, so what
    /// waits in this one's name ends. A renewed login shares it.
    over: Arc<AtomicBool>,
    /// Whether that one may do other things, so what waits in the name of
    /// this one's logins ends. A user with a new password shares it.
    rights_over: Arc<AtomicBool>,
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
            over: Arc::default(),
            rights_over: Arc::default(),
            user,
        }
    }

    /// The same user as `user` has it now. What waits in this one's name is
    /// told, and what waits in the name of its logins unless only the
    /// password is another.
    pub(super) fn changed(&self, revision: u64, user: User) -> Self {
        let mut changed = Self::new(self.users_id, revision, user);
        self.over.store(true, Ordering::Release);
        if self.user.same_rights(&changed.user) {
            changed.rights_over = Arc::clone(&self.rights_over);
        } else {
            self.rights_over.store(true, Ordering::Release);
        }
        changed
    }

    /// Tells what waits in this user's name or in the name of its logins
    /// that it is gone, and the sessions of a login that it ended.
    pub(super) fn removed(&self) {
        self.over.store(true, Ordering::Release);
        self.rights_over.store(true, Ordering::Release);
        if self.user.issuer().is_some()
            && let Some(ends) = &self.ends
        {
            ends.store(0, Ordering::Release);
        }
    }

    /// Whether what waits in the user's own name ends: the user was changed
    /// or removed since, or expired by `now_ms`.
    pub(super) fn over(&self, now_ms: fn() -> i64) -> bool {
        self.over.load(Ordering::Acquire) || self.ended(now_ms)
    }

    /// Whether what waits in the name of the user's logins ends: the user's
    /// rights were changed or removed since, or it expired by `now_ms`.
    pub(super) fn rights_over(&self, now_ms: fn() -> i64) -> bool {
        self.rights_over.load(Ordering::Acquire) || self.ended(now_ms)
    }

    fn ended(&self, now_ms: fn() -> i64) -> bool {
        let ended = |at| at <= u64::try_from(now_ms()).unwrap_or(0);
        self.expires_at_ms().is_some_and(ended)
    }

    /// The same login as `user` has it now, its end told to the sessions
    /// that hold this one (ADR-062). What comes after ends what waits since
    /// before as well.
    pub(super) fn renewed(&self, user: User) -> Self {
        let mut renewed = Self::new(self.users_id, self.revision, user);
        renewed.over = Arc::clone(&self.over);
        renewed.rights_over = Arc::clone(&self.rights_over);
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
mod tests;
