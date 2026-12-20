//! What the clients of a run did (ADR-045): each operation with the time its
//! client sent it, the time the answer came and what the answer said, and
//! every member's last read of every Flow once the faults ended.

use std::collections::BTreeMap;
use std::time::Duration;

/// An operation's time on the run's clock, from sending to its answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Span {
    pub(crate) start: Duration,
    pub(crate) end: Duration,
}

impl Span {
    /// Whether this operation ended before `later` started.
    pub(crate) fn before(self, later: Self) -> bool {
        self.end < later.start
    }
}

/// What an answer said of its command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Outcome<T> {
    /// It ran, and answered this.
    Done(T),
    /// The answer says nothing ran.
    Refused(String),
    /// No answer, or one that cannot say whether it ran.
    Unknown(String),
}

impl<T> Outcome<T> {
    /// What it answered, if it ran.
    pub(crate) const fn done(&self) -> Option<&T> {
        match self {
            Self::Done(value) => Some(value),
            Self::Refused(_) | Self::Unknown(_) => None,
        }
    }

    /// Whether it may have run.
    pub(crate) const fn may_have_run(&self) -> bool {
        !matches!(self, Self::Refused(_))
    }
}

/// A lease a claim answered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Lease {
    pub(crate) flow: String,
    pub(crate) fence: u64,
    pub(crate) token: String,
}

/// How far on a Flow is, in the order its states come in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Phase {
    Queued,
    Running,
    Completed,
}

/// A Flow as a read showed it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Seen {
    Absent,
    Present {
        phase: Phase,
        fence: u64,
        version: u64,
    },
}

impl Seen {
    /// Where it stands in the order a Flow's states come in: by fence, then
    /// by phase; absent before every other.
    pub(crate) const fn rank(self) -> Option<(u64, Phase)> {
        match self {
            Self::Absent => None,
            Self::Present { phase, fence, .. } => Some((fence, phase)),
        }
    }

    /// Its version; nought while absent.
    pub(crate) const fn version(self) -> u64 {
        match self {
            Self::Absent => 0,
            Self::Present { version, .. } => version,
        }
    }
}

/// What one operation did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Act {
    Create {
        flow: String,
        outcome: Outcome<()>,
    },
    Claim {
        outcome: Outcome<Vec<Lease>>,
    },
    Complete {
        flow: String,
        fence: u64,
        outcome: Outcome<()>,
    },
    Extend {
        flow: String,
        fence: u64,
        outcome: Outcome<()>,
    },
    Read {
        flow: String,
        /// The member's index: 0 is `m1`.
        member: usize,
        outcome: Outcome<Seen>,
    },
}

/// One operation of one client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Op {
    pub(crate) client: usize,
    pub(crate) span: Span,
    pub(crate) act: Act,
}

/// A run's operations, and each member's last read of each Flow.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct History {
    pub(crate) ops: Vec<Op>,
    /// By member: each Flow as the member read it once the faults ended.
    pub(crate) last: Vec<BTreeMap<String, Seen>>,
}
