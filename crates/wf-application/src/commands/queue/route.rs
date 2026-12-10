//! Replicated group routing metadata (ADR-018, ADR-020).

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
