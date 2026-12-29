//! What a group's member has left of its memory and its disk (ADR-060). Its
//! node looks at both and says how much there is; the consensus adapter
//! carries that between the members, and tells the node of the one that leads
//! what most of them have.

/// How much a member has left.
///
/// ```
/// use wf_ports::consensus::reserves::Left;
///
/// // One with room for everything, and one that is out of it.
/// assert!(Left::AMPLE.level() < Left::NONE.level());
/// assert_eq!(Left::NONE.room, Some(0));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Left {
    /// How far its memory has run down: 0 while there is room for new Flows,
    /// and more with each kind of request that has none any more.
    pub memory: u8,
    /// How far its disk has.
    pub disk: u8,
    /// Whether it has room for one more small change that adds to a Flow.
    pub small: bool,
    /// Whether it has for a large one.
    pub large: bool,
    /// The bytes its log may still take; `None` when nothing limits them.
    pub room: Option<u64>,
}

impl Left {
    /// What a member has that is short of nothing, or does not look.
    pub const AMPLE: Self = Self {
        memory: 0,
        disk: 0,
        small: true,
        large: true,
        room: None,
    };

    /// What one has that can take nothing at all.
    pub const NONE: Self = Self {
        memory: u8::MAX,
        disk: u8::MAX,
        small: false,
        large: false,
        room: Some(0),
    };

    /// How far whichever has run down more has.
    #[must_use]
    pub fn level(&self) -> u8 {
        self.memory.max(self.disk)
    }
}

/// What most of a group's voters have left, at the least: a change is
/// committed once that many hold it.
///
/// ```
/// use wf_ports::consensus::reserves::Common;
///
/// // They take everything but new Flows, and the leader's log may grow to
/// // these bytes, counted as `Reserves::given` counts them.
/// let common = Common { level: 1, small: true, large: true, until: Some(1 << 30) };
/// assert_eq!(common.level, 1);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Common {
    /// How far what they have has run down, as [`Left::level`] says.
    pub level: u8,
    /// Whether they have room for one more small change that adds to a Flow.
    pub small: bool,
    /// Whether they have for a large one.
    pub large: bool,
    /// How many bytes the leader's node may have given its log in all when
    /// theirs have no more room; `None` when nothing limits them.
    pub until: Option<u64>,
}

/// What a member's node knows of its memory and disk, and is told of the
/// others'. Every call may come from a thread that must not wait. A node that
/// does not look has room for everything, which is what each call says unless
/// it is implemented ([`Ample`]).
pub trait Reserves: Send + Sync {
    /// What this member has left now.
    fn left(&self) -> Left {
        Left::AMPLE
    }

    /// Whether the log takes `bytes` of entries another member sent. They
    /// are counted when it does.
    fn take(&self, bytes: u64) -> bool {
        let _ = bytes;
        true
    }

    /// Whether the disk has room for `others` bytes of snapshots other members
    /// took, and beside them, when `own`, for the next of this member's own,
    /// which may be half written.
    fn fits(&self, others: u64, own: bool) -> bool {
        let _ = (others, own);
        true
    }

    /// Whether the disk is short and a snapshot would free some of it.
    fn wants_snapshot(&self) -> bool {
        false
    }

    /// The bytes this node gave its log since it opened, but for those that
    /// may still be on their way to the other members.
    fn given(&self) -> u64 {
        0
    }

    /// What most of the group's voters have left, while this member leads;
    /// `None` once it does not. Told again and again.
    fn group(&self, common: Option<Common>) {
        let _ = common;
    }
}

/// A member that does not look at its memory or its disk.
///
/// ```
/// use wf_ports::consensus::reserves::{Ample, Left, Reserves};
///
/// assert_eq!(Ample.left(), Left::AMPLE);
/// assert!(Ample.take(1 << 30));
/// ```
#[derive(Clone, Copy, Debug, Default)]
pub struct Ample;

impl Reserves for Ample {}
