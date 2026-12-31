//! The native operation codes (ADR-011, ADR-038): the opcode each
//! stateless command has on the native port. The TCP adapter routes frames
//! by them, and the HTTP adapter checks a command descriptor's `opcode`
//! against its `command` with them.

/// `PING`.
pub const PING: u16 = 0x0003;
/// `COMMAND_EXEC`: a command sent as text, its name and its arguments.
pub const COMMAND_EXEC: u16 = 0x0100;
/// `FLOW.CLAIM_DUE`.
pub const FLOW_CLAIM_DUE: u16 = 0x0203;
/// `FLOW.CREATE_MANY`.
pub const FLOW_CREATE_MANY: u16 = 0x020F;
/// `FLOW.COMPLETE_MANY`.
pub const FLOW_COMPLETE_MANY: u16 = 0x0210;
/// `FLOW.RECLAIM`.
pub const FLOW_RECLAIM: u16 = 0x0215;
/// `FLOW.COMPLETE_AND_CLAIM` (ADR-036).
pub const FLOW_COMPLETE_AND_CLAIM: u16 = 0x025C;
/// `FLOW.PUSH.SUBSCRIBE` (ADR-037).
pub const FLOW_PUSH_SUBSCRIBE: u16 = 0x025D;
/// `FLOW.PUSH.CREDIT` (ADR-037).
pub const FLOW_PUSH_CREDIT: u16 = 0x025E;
/// `FLOW.PUSH.UNSUBSCRIBE` (ADR-037).
pub const FLOW_PUSH_UNSUBSCRIBE: u16 = 0x025F;

/// The command a stateless caller names by `code`: `PING`, `COMMAND_EXEC`,
/// a Flow command or a member role command. The connection's own opcodes
/// (the handshake, `AUTH`, `QUIT`, `SHARDS`, `PIPELINE`) have none.
#[must_use]
pub const fn command_name(code: u16) -> Option<&'static str> {
    Some(match code {
        PING => "PING",
        COMMAND_EXEC => "COMMAND_EXEC",
        FLOW_CLAIM_DUE => "FLOW.CLAIM_DUE",
        FLOW_CREATE_MANY => "FLOW.CREATE_MANY",
        FLOW_COMPLETE_MANY => "FLOW.COMPLETE_MANY",
        FLOW_RECLAIM => "FLOW.RECLAIM",
        FLOW_COMPLETE_AND_CLAIM => "FLOW.COMPLETE_AND_CLAIM",
        FLOW_PUSH_SUBSCRIBE => "FLOW.PUSH.SUBSCRIBE",
        FLOW_PUSH_CREDIT => "FLOW.PUSH.CREDIT",
        FLOW_PUSH_UNSUBSCRIBE => "FLOW.PUSH.UNSUBSCRIBE",
        other => match (flow_name(other), cluster_name(other)) {
            (Some(name), _) | (None, Some(name)) => name,
            (None, None) => return None,
        },
    })
}

/// The member role command (ADR-020) at `code`.
#[must_use]
pub const fn cluster_name(code: u16) -> Option<&'static str> {
    Some(match code {
        0x0309 => "CLUSTER.PROMOTE",
        0x030A => "CLUSTER.DEMOTE",
        0x030B => "CLUSTER.ROLE",
        _ => return None,
    })
}

/// The code of member role command `name`; zero for any other name.
#[must_use]
pub fn cluster_code(name: &str) -> u16 {
    match name {
        "CLUSTER.PROMOTE" => 0x0309,
        "CLUSTER.DEMOTE" => 0x030A,
        "CLUSTER.ROLE" => 0x030B,
        _ => 0,
    }
}

/// The Flow command whose typed-map frame has `code` (ADR-014); the Flow
/// commands with their own constants above are not among them.
#[must_use]
pub const fn flow_name(code: u16) -> Option<&'static str> {
    Some(match code {
        0x0201 => "FLOW.CREATE",
        0x0202 => "FLOW.GET",
        0x0204 => "FLOW.COMPLETE",
        0x0205 => "FLOW.TRANSITION",
        0x0206 => "FLOW.RETRY",
        0x0207 => "FLOW.FAIL",
        0x0208 => "FLOW.CANCEL",
        0x0209 => "FLOW.EXTEND_LEASE",
        0x020A => "FLOW.HISTORY",
        0x020B => "FLOW.VALUE.PUT",
        0x020C => "FLOW.VALUE.MGET",
        0x020D => "FLOW.SIGNAL",
        0x0211 => "FLOW.TRANSITION_MANY",
        0x0212 => "FLOW.RETRY_MANY",
        0x0213 => "FLOW.FAIL_MANY",
        0x0214 => "FLOW.CANCEL_MANY",
        0x0216 => "FLOW.REWIND",
        0x021C => "FLOW.INFO",
        0x021E => "FLOW.POLICY.SET",
        0x021F => "FLOW.POLICY.GET",
        0x0220 => "FLOW.SPAWN_CHILDREN",
        0x0221 => "FLOW.RETENTION_CLEANUP",
        0x0222 => "FLOW.STEP_CONTINUE",
        0x0223 => "FLOW.START_AND_CLAIM",
        0x0224 => "FLOW.RUN_STEPS_MANY",
        0x0225 => "FLOW.SCHEDULE.CREATE",
        0x0226 => "FLOW.SCHEDULE.GET",
        0x0227 => "FLOW.SCHEDULE.DELETE",
        0x0228 => "FLOW.SCHEDULE.FIRE_DUE",
        0x0229 => "FLOW.SCHEDULE.LIST",
        0x022A => "FLOW.SCHEDULE.FIRE",
        0x022B => "FLOW.SCHEDULE.PAUSE",
        0x022C => "FLOW.SCHEDULE.RESUME",
        0x022D => "FLOW.STATS",
        0x022E => "FLOW.ATTRIBUTES",
        0x022F => "FLOW.ATTRIBUTE_VALUES",
        0x0231 => "FLOW.QUERY",
        0x0240 => "FLOW.EFFECT.RESERVE",
        0x0241 => "FLOW.EFFECT.CONFIRM",
        0x0242 => "FLOW.EFFECT.FAIL",
        0x0243 => "FLOW.EFFECT.COMPENSATE",
        0x0244 => "FLOW.EFFECT.GET",
        0x0245 => "FLOW.GOVERNANCE.LEDGER",
        0x0246 => "FLOW.APPROVAL.REQUEST",
        0x0247 => "FLOW.APPROVAL.APPROVE",
        0x0248 => "FLOW.APPROVAL.REJECT",
        0x0249 => "FLOW.APPROVAL.GET",
        0x024A => "FLOW.CIRCUIT.OPEN",
        0x024B => "FLOW.CIRCUIT.CLOSE",
        0x024C => "FLOW.CIRCUIT.GET",
        0x024D => "FLOW.BUDGET.RESERVE",
        0x024E => "FLOW.BUDGET.GET",
        0x024F => "FLOW.LIMIT.LEASE",
        0x0250 => "FLOW.LIMIT.SPEND",
        0x0251 => "FLOW.LIMIT.RELEASE",
        0x0252 => "FLOW.LIMIT.GET",
        0x0253 => "FLOW.APPROVAL.LIST",
        0x0254 => "FLOW.GOVERNANCE.OVERVIEW",
        0x0255 => "FLOW.BUDGET.LIST",
        0x0256 => "FLOW.LIMIT.LIST",
        0x0257 => "FLOW.BUDGET.COMMIT",
        0x0258 => "FLOW.BUDGET.RELEASE",
        0x0259 => "FLOW.FORK",
        0x025A => "FLOW.FORK.GET",
        0x025B => "FLOW.FORK.CANCEL",
        0x0261 => "FLOW.RELEASE",
        0x0262 => "FLOW.RELEASE_MANY",
        0x0263 => "FLOW.WORKER_HEARTBEAT",
        0x0264 => "FLOW.WORKER_LEAVE",
        0x0265 => "FLOW.WORKERS",
        0x0266 => "FLOW.ARCHIVE.STATUS",
        0x0267 => "FLOW.ARCHIVE.GET",
        0x0268 => "FLOW.ARCHIVE.LIST",
        0x0269 => "FLOW.ARCHIVE.RESTORE",
        0x026A => "FLOW.ARCHIVE.ERASE",
        _ => return None,
    })
}

/// The code of Flow command `name`'s typed-map frame; zero for any other
/// name.
#[must_use]
pub fn flow_code(name: &str) -> u16 {
    match name {
        "FLOW.CREATE" => 0x0201,
        "FLOW.GET" => 0x0202,
        "FLOW.COMPLETE" => 0x0204,
        "FLOW.TRANSITION" => 0x0205,
        "FLOW.RETRY" => 0x0206,
        "FLOW.FAIL" => 0x0207,
        "FLOW.CANCEL" => 0x0208,
        "FLOW.EXTEND_LEASE" => 0x0209,
        "FLOW.HISTORY" => 0x020A,
        "FLOW.VALUE.PUT" => 0x020B,
        "FLOW.VALUE.MGET" => 0x020C,
        "FLOW.SIGNAL" => 0x020D,
        "FLOW.TRANSITION_MANY" => 0x0211,
        "FLOW.RETRY_MANY" => 0x0212,
        "FLOW.FAIL_MANY" => 0x0213,
        "FLOW.CANCEL_MANY" => 0x0214,
        "FLOW.REWIND" => 0x0216,
        "FLOW.INFO" => 0x021C,
        "FLOW.POLICY.SET" => 0x021E,
        "FLOW.POLICY.GET" => 0x021F,
        "FLOW.SPAWN_CHILDREN" => 0x0220,
        "FLOW.RETENTION_CLEANUP" => 0x0221,
        "FLOW.STEP_CONTINUE" => 0x0222,
        "FLOW.START_AND_CLAIM" => 0x0223,
        "FLOW.RUN_STEPS_MANY" => 0x0224,
        "FLOW.SCHEDULE.CREATE" => 0x0225,
        "FLOW.SCHEDULE.GET" => 0x0226,
        "FLOW.SCHEDULE.DELETE" => 0x0227,
        "FLOW.SCHEDULE.FIRE_DUE" => 0x0228,
        "FLOW.SCHEDULE.LIST" => 0x0229,
        "FLOW.SCHEDULE.FIRE" => 0x022A,
        "FLOW.SCHEDULE.PAUSE" => 0x022B,
        "FLOW.SCHEDULE.RESUME" => 0x022C,
        "FLOW.STATS" => 0x022D,
        "FLOW.ATTRIBUTES" => 0x022E,
        "FLOW.ATTRIBUTE_VALUES" => 0x022F,
        "FLOW.QUERY" => 0x0231,
        "FLOW.EFFECT.RESERVE" => 0x0240,
        "FLOW.EFFECT.CONFIRM" => 0x0241,
        "FLOW.EFFECT.FAIL" => 0x0242,
        "FLOW.EFFECT.COMPENSATE" => 0x0243,
        "FLOW.EFFECT.GET" => 0x0244,
        "FLOW.GOVERNANCE.LEDGER" => 0x0245,
        "FLOW.APPROVAL.REQUEST" => 0x0246,
        "FLOW.APPROVAL.APPROVE" => 0x0247,
        "FLOW.APPROVAL.REJECT" => 0x0248,
        "FLOW.APPROVAL.GET" => 0x0249,
        "FLOW.CIRCUIT.OPEN" => 0x024A,
        "FLOW.CIRCUIT.CLOSE" => 0x024B,
        "FLOW.CIRCUIT.GET" => 0x024C,
        "FLOW.BUDGET.RESERVE" => 0x024D,
        "FLOW.BUDGET.GET" => 0x024E,
        "FLOW.LIMIT.LEASE" => 0x024F,
        "FLOW.LIMIT.SPEND" => 0x0250,
        "FLOW.LIMIT.RELEASE" => 0x0251,
        "FLOW.LIMIT.GET" => 0x0252,
        "FLOW.APPROVAL.LIST" => 0x0253,
        "FLOW.GOVERNANCE.OVERVIEW" => 0x0254,
        "FLOW.BUDGET.LIST" => 0x0255,
        "FLOW.LIMIT.LIST" => 0x0256,
        "FLOW.BUDGET.COMMIT" => 0x0257,
        "FLOW.BUDGET.RELEASE" => 0x0258,
        "FLOW.FORK" => 0x0259,
        "FLOW.FORK.GET" => 0x025A,
        "FLOW.FORK.CANCEL" => 0x025B,
        "FLOW.RELEASE" => 0x0261,
        "FLOW.RELEASE_MANY" => 0x0262,
        "FLOW.WORKER_HEARTBEAT" => 0x0263,
        "FLOW.WORKER_LEAVE" => 0x0264,
        "FLOW.WORKERS" => 0x0265,
        "FLOW.ARCHIVE.STATUS" => 0x0266,
        "FLOW.ARCHIVE.GET" => 0x0267,
        "FLOW.ARCHIVE.LIST" => 0x0268,
        "FLOW.ARCHIVE.RESTORE" => 0x0269,
        "FLOW.ARCHIVE.ERASE" => 0x026A,
        _ => 0,
    }
}
