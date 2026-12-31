//! The kinds of log records, and the format level that brought each
//! (ADR-047). A kind goes in a group's log only once its level is active, so
//! a new one is added here with the level it needs.

pub(super) const CREATE: u8 = 1;
pub(super) const CLAIM: u8 = 2;
pub(super) const COMPLETE: u8 = 3;
pub(super) const RECLAIM: u8 = 4;
pub(super) const EXPIRE: u8 = 5;
pub(super) const MARKER: u8 = 6;
pub(super) const PUT: u8 = 7;
pub(super) const SHARED: u8 = 8;
pub(super) const GROUP: u8 = 9;
pub(super) const POLICY: u8 = 10;
pub(super) const GOVERNANCE: u8 = 11;
/// After-images sharing one payload, logged with it once (perf note P1).
pub(super) const RUN: u8 = 12;
// 13..=15 were v0.2.0's withdrawn KEY_SET/KEY_REMOVE/KEY_EXPIRY (still
// published); their data dirs must fail to replay, never replay as lifecycle:
// never reuse 13..=15.
pub(super) const EXTEND_LEASE: u8 = 16;
pub(super) const TRANSITION: u8 = 17;
pub(super) const FAIL: u8 = 18;
pub(super) const RETRY: u8 = 19;
pub(super) const CANCEL: u8 = 20;
pub(super) const STEP_CONTINUE: u8 = 21;
pub(super) const SIGNAL: u8 = 22;
pub(super) const CLAIM_CREDITED: u8 = 23;
pub(super) const RECLAIM_CREDITED: u8 = 24;
pub(super) const LIMIT_SPEND: u8 = 25;
pub(super) const LIMIT_LEASE: u8 = 26;
pub(super) const LIMIT_RELEASE: u8 = 27;
pub(super) const START_AND_CLAIM: u8 = 28;
/// The group's format level, raised.
pub(super) const LEVEL: u8 = 29;
/// A finished Flow, back from the archive (ADR-068).
pub(super) const RESTORED: u8 = 30;
/// The old values of a Flow that nothing names, gone (ADR-069).
pub(super) const UNNAMED: u8 = 31;

/// The level that brought record kind `kind`; `None` for a kind this release
/// does not know.
#[cfg(test)]
pub(super) const fn level(kind: u8) -> Option<u16> {
    match kind {
        CREATE | CLAIM | COMPLETE | RECLAIM | EXPIRE | MARKER | PUT | SHARED | GROUP | POLICY
        | GOVERNANCE | RUN | EXTEND_LEASE | TRANSITION | FAIL | RETRY | CANCEL | STEP_CONTINUE
        | SIGNAL | CLAIM_CREDITED | RECLAIM_CREDITED | LIMIT_SPEND | LIMIT_LEASE
        | LIMIT_RELEASE | START_AND_CLAIM => Some(1),
        LEVEL => Some(2),
        RESTORED => Some(5),
        UNNAMED => Some(6),
        _ => None,
    }
}
