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

/// How far on a Flow is: waiting for a claim, running under a lease, or
/// ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Phase {
    /// Queued, or moved to another state, until a claim takes it.
    Waiting,
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl Phase {
    /// Whether the Flow ended.
    pub(crate) const fn ended(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }
}

/// Where a Flow at `fence` in `phase` stands in the order its states come
/// in: by fence, then running, waiting once its lease let it go, and ended.
/// None runs at a fence a release gave.
pub(crate) const fn rank(fence: u64, phase: Phase) -> (u64, u8) {
    let order = match phase {
        Phase::Running => 0,
        Phase::Waiting => 1,
        Phase::Completed | Phase::Failed | Phase::Cancelled => 2,
    };
    (fence, order)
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
    /// Where it stands in the order a Flow's states come in ([`rank`]);
    /// absent before every other.
    pub(crate) const fn rank(self) -> Option<(u64, u8)> {
        match self {
            Self::Absent => None,
            Self::Present { phase, fence, .. } => Some(rank(fence, phase)),
        }
    }

    /// Its fence and phase; none while absent.
    pub(crate) const fn state(self) -> Option<(u64, Phase)> {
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

/// A command a worker sends under a Flow's fence, with its lease, or
/// without one for a Flow that waits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Change {
    /// Ends it completed.
    Complete,
    /// Moves its lease's deadline.
    Extend,
    /// Ends it failed.
    Fail,
    /// Lets it go, for a claim after a backoff; once its retries ran out, it
    /// ends it failed.
    Retry,
    /// Hands it back, for a claim at once, at a fence of its own.
    Release,
    /// Lets it go in another state, for a claim at once.
    Transition,
    /// Ends it cancelled.
    Cancel,
}

impl Change {
    /// What a run's summary calls it.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Extend => "extend",
            Self::Fail => "fail",
            Self::Retry => "retry",
            Self::Release => "release",
            Self::Transition => "transition",
            Self::Cancel => "cancel",
        }
    }

    /// The fence it leaves its Flow at when it runs at `fence`: a release
    /// raises it, so that its lease does nothing more.
    pub(crate) const fn leaves(self, fence: u64) -> u64 {
        match self {
            Self::Release => fence.saturating_add(1),
            _ => fence,
        }
    }

    /// The phases it may leave its Flow in, at the fence it leaves, when it
    /// runs; none for an extension, which leaves it running.
    pub(crate) const fn makes(self) -> &'static [Phase] {
        match self {
            Self::Complete => &[Phase::Completed],
            Self::Extend => &[],
            Self::Fail => &[Phase::Failed],
            Self::Retry => &[Phase::Waiting, Phase::Failed],
            Self::Release | Self::Transition => &[Phase::Waiting],
            Self::Cancel => &[Phase::Cancelled],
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
        /// The partitions it claims from.
        partitions: Vec<String>,
        outcome: Outcome<Vec<Lease>>,
    },
    /// A change under the Flow's fence.
    Change {
        change: Change,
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
