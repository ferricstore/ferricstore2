//! Replicated group metadata: routing (ADR-018), roles (ADR-020) and the
//! format level (ADR-047).

use std::collections::BTreeMap;

/// A member's role in its group (ADR-020).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemberRole {
    /// Votes, may lead and counts toward every quorum.
    Voter,
    /// Takes and applies every committed entry and answers reads, but
    /// never votes, never leads and counts toward no quorum.
    Replica,
}

impl MemberRole {
    /// The name `CLUSTER.ROLE` answers.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Voter => "voter",
            Self::Replica => "replica",
        }
    }
}

/// A replicated group's leadership as one member knows it (ADR-018).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Route {
    /// The leading member, if one is known.
    pub leader: Option<u64>,
    /// The Raft term: it changes whenever leadership does.
    pub term: u64,
}

/// A group's active format level, and the newest level each member reads
/// (ADR-047).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FormatLevels {
    /// The level the group writes.
    pub active: u16,
    /// The newest level each member reads, by member; `None` for one that
    /// did not answer.
    pub newest: BTreeMap<u64, Option<u16>>,
}

/// The members that keep a group at the format level it writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HeldBack {
    /// These did not answer.
    Silent(Vec<u64>),
    /// These run an older release than another member.
    Older(Vec<u64>),
    /// This member does not lead; another member leads when known, never
    /// this one.
    NotLeader(Option<u64>),
}

impl FormatLevels {
    /// The level the group can be raised to: the newest any member reads,
    /// once every member reads it, never below the active one.
    ///
    /// # Errors
    /// The members that hold it back.
    pub fn target(&self) -> Result<u16, HeldBack> {
        let silent = self.members(|newest| newest.is_none());
        if !silent.is_empty() {
            return Err(HeldBack::Silent(silent));
        }
        let newest = self.newest.values().copied().flatten().max();
        let target = newest.unwrap_or(self.active);
        if target <= self.active {
            return Ok(self.active);
        }
        let older = self.members(|newest| newest < Some(target));
        if older.is_empty() {
            Ok(target)
        } else {
            Err(HeldBack::Older(older))
        }
    }

    /// The members whose answer is one `of` these.
    fn members(&self, of: impl Fn(Option<u16>) -> bool) -> Vec<u64> {
        self.newest
            .iter()
            .filter(|(_, newest)| of(**newest))
            .map(|(member, _)| *member)
            .collect()
    }
}
