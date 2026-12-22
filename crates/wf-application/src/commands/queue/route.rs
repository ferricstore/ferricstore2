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

impl FormatLevels {
    /// The level the group can be raised to: the newest every member reads,
    /// never below the active one.
    ///
    /// # Errors
    /// The members that did not answer.
    pub fn common(&self) -> Result<u16, Vec<u64>> {
        let silent: Vec<u64> = self
            .newest
            .iter()
            .filter(|(_, newest)| newest.is_none())
            .map(|(member, _)| *member)
            .collect();
        if !silent.is_empty() {
            return Err(silent);
        }
        Ok(self
            .newest
            .values()
            .flatten()
            .min()
            .map_or(self.active, |common| self.active.max(*common)))
    }
}
