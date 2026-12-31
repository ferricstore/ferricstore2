//! The format level (ADR-047): one number for every form a member must read
//! to stay in its group, which are the kinds of its log records, the form of
//! the group's snapshots and the requests between members. A release reads
//! every level up to its newest.

/// The level every release reads: what 0.2.8 to 0.2.10 write.
pub const OLDEST: u16 = 1;

/// The newest level this release reads. Level 2 adds the record that raises a
/// group's level, the snapshot that carries it, and [`RELEASES`]; level 3
/// adds [`LISTS`]; level 4 adds [`LOGINS`]; level 5 adds [`ARCHIVE`]; level 6
/// adds [`OLD_VALUES`].
pub const NEWEST: u16 = 6;

/// The level that adds a Flow's count of releases, the history event of one
/// and the policy key that bounds them (ADR-048).
pub const RELEASES: u16 = 2;

/// The level at which a history in a snapshot or a cold file may hold the
/// lists its events share once (ADR-058).
pub const LISTS: u16 = 3;

/// The level that adds temporary logins and the rule on who may issue them
/// (ADR-062). A release before it leaves such a user out.
pub const LOGINS: u16 = 4;

/// The level that adds the policy key that keeps finished Flows in a store,
/// and the record of each pack of them (ADR-068).
pub const ARCHIVE: u16 = 5;

/// The level that adds the record of the old values of a Flow that went, since
/// nothing named them (ADR-069). A group below it keeps them all.
pub const OLD_VALUES: u16 = 6;

/// What a member answered when asked for the newest level it reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reads {
    /// Every level up to this one. A member that refused the question runs a
    /// release from before the gate, which reads the [`OLDEST`] alone.
    Upto(u16),
    /// It did not answer, so nothing is known of it.
    Unknown,
}
