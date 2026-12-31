//! What the cold writer's answer says of a Flow (ADR-016): its image is a stub's
//! only while the Flow is what it was when that was written.

use wf_application::commands::flow::record::FromPack;
use wf_storage::cold::Location;

use super::super::retention::removal_slot_of;
use super::super::{Entry, Key};
use super::listed::Mark;
use super::{Stub, values};

/// A stub from already-interned `(flow_type, state)` ids; none when the
/// file or offset of `loc` does not fit the stub's 32 bits (ADR-026).
pub(super) fn stub_with_ids(
    loc: Location,
    (flow_type, state): (u32, u32),
    (updated_at, sequence, priority, removal): (u64, u64, u8, u64),
    (history, values): (u64, u64),
) -> Option<Stub> {
    let (Ok(file), Ok(offset)) = (u32::try_from(loc.file), u32::try_from(loc.offset)) else {
        return None;
    };
    Some(Stub {
        file,
        offset,
        length: loc.length,
        flow_type,
        state,
        updated_at,
        sequence,
        priority,
        removal,
        history: u32::try_from(history).unwrap_or(u32::MAX),
        values: u32::try_from(values).unwrap_or(u32::MAX),
        mark: Mark::NEW,
        restored: false,
    })
}

/// What a Flow was when its image was written: another version, removal time or
/// pack since then makes that image an old one, and so do fewer old values.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(in super::super) struct Seen {
    pub(in super::super) version: u64,
    pub(in super::super) removal: u64,
    /// The mark of the archive changes without a new version (ADR-068).
    pub(in super::super) from_pack: Option<Box<FromPack>>,
    /// How many old values it had: some may go without a new version (ADR-069).
    pub(in super::super) old: usize,
}

impl Seen {
    /// `entry` as it is now, with the time it is removed at.
    pub(super) fn of(entry: &Entry, removal: u64) -> Self {
        Self {
            version: entry.record.version(),
            removal,
            from_pack: from_pack(entry).cloned().map(Box::new),
            old: old(entry),
        }
    }

    /// Whether `entry` is what was seen but for old values that went since, so
    /// nothing else has it written again.
    pub(super) fn had_more(&self, entry: &Entry) -> bool {
        entry.record.version() == self.version && old(entry) < self.old
    }
}

/// How many old values `entry` has.
fn old(entry: &Entry) -> usize {
    let meta = entry.meta.as_deref();
    meta.map_or(0, |meta| meta.retained.len())
}

/// A durable image of a Flow that finished, as the writer thread answers.
pub(in super::super) struct Ack {
    pub(in super::super) key: Key,
    pub(in super::super) seen: Seen,
    pub(in super::super) location: Location,
}

/// The pack that `entry` says it is from.
pub(super) fn from_pack(entry: &Entry) -> Option<&FromPack> {
    entry.meta.as_deref()?.from_pack.as_deref()
}

/// The stub of `entry`, whose image is at `location`, if it is what was `seen`.
pub(super) fn make_stub(
    retention_ms: u64,
    (seen, location): (&Seen, Location),
    entry: &Entry,
) -> Option<Stub> {
    let removal = seen.removal;
    let same = entry.record.version() == seen.version
        && old(entry) == seen.old
        && from_pack(entry) == seen.from_pack.as_deref()
        && removal_slot_of(retention_ms, entry).is_some_and(|(until, _)| until == removal);
    if !same {
        return None;
    }
    stub_with_ids(
        location,
        (entry.type_id, entry.state_id),
        (
            entry.record.updated_at().get(),
            entry.sequence,
            entry.priority,
            removal,
        ),
        (u64::from(entry.history.len()), u64::from(values(entry))),
    )
}
