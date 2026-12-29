//! Loading a snapshot into fresh shards (ADR-013), item by item (ADR-054): a
//! record is in its shard before the next is read. What does not depend on
//! an order across shards goes where it belongs as it comes; the policies,
//! which index the records there are, the users, which are shard 0's, and what
//! names stubs wait for the end. Big values go to disk as they come, while it
//! has room. A finished Flow stays, for the kept versions that come after it:
//! those of a node are on disk but for the last round's.

use std::io::Read;

use wf_application::commands::flow::governance::Kind;
use wf_application::commands::queue::Partition;
use wf_storage::snapshot::files::stubs::StubFiles;
use wf_storage::snapshot::files::{SnapshotError, SnapshotFiles};

use crate::supervision::shard::image::read::{Items, Unread, record_limits};
use crate::supervision::shard::image::{Holding, Policy, Stored};
use crate::supervision::shard::state::ShardState;
use crate::supervision::shard::state::cold::pace::Pace;

use super::super::cold::SETTLE;
use super::super::replay::Cut;
use super::super::router::shard_index;
use super::NodeError;
use super::form;
use super::restore::{Gone, restore_stubs};

impl From<Unread> for NodeError {
    fn from(unread: Unread) -> Self {
        match unread {
            Unread::Unavailable => Self::Snapshot(SnapshotError::Unavailable),
            Unread::Malformed => Self::SnapshotImage,
        }
    }
}

/// Whether the disk has room for big values. What a node wrote after its
/// snapshot is there until the snapshot is read and tells which files are
/// used, and replay moves the values that stayed in memory till then.
pub(in super::super) type Room<'a> = &'a dyn Fn() -> bool;

/// The states a snapshot is loaded into.
struct Shards<'a> {
    states: &'a mut [ShardState],
    room: Room<'a>,
    count: u16,
    /// When the big values loaded so far go to disk.
    pace: Pace,
}

impl Shards<'_> {
    fn of(&mut self, partition: &Partition) -> Result<&mut ShardState, NodeError> {
        state_for(self.states, partition, self.count)
    }

    /// Moves the big values loaded so far to disk once enough, a record of
    /// `bytes` more, was.
    fn loaded(&mut self, bytes: u64) {
        let bytes = usize::try_from(bytes).unwrap_or(usize::MAX);
        let Some(due) = self.pace.arrived(bytes) else {
            return;
        };
        if !(self.room)() {
            return;
        }
        for state in self.states.iter_mut() {
            state.place(Some(due.noted_by));
        }
        if due.wait {
            for state in self.states.iter_mut() {
                state.settle_noted_by(Some(due.noted_by), SETTLE);
            }
        }
    }
}

pub(super) fn state_for<'a>(
    states: &'a mut [ShardState],
    partition: &Partition,
    shards: u16,
) -> Result<&'a mut ShardState, NodeError> {
    shard_index(partition, shards)
        .and_then(|index| states.get_mut(index))
        .ok_or(NodeError::SnapshotImage)
}

/// What waits until every image was read.
#[derive(Default)]
struct Later {
    policies: Vec<Policy>,
    /// Each user, and the image that held it.
    users: Vec<(usize, Vec<u8>, Vec<u8>)>,
    /// The earliest removal each shard had scheduled.
    lows: Vec<u64>,
    gone: Gone,
    holdings: Vec<Holding>,
    stored: Vec<Stored>,
}

/// Loads the newest snapshot of `files`, if there is one.
pub(in super::super) fn newest(
    files: &SnapshotFiles,
    (states, room): (&mut [ShardState], Room<'_>),
    shards: u16,
    stubs: &mut StubFiles,
) -> Result<Option<Cut>, NodeError> {
    let Some((id, mut body)) = files.newest()? else {
        stubs.adopt(&[])?;
        return Ok(None);
    };
    load((states, room), (id, &mut body), shards, stubs).map(Some)
}

/// Loads snapshot `id` into `states`, routing each record by partition, and
/// names its stub files in `stubs`.
pub(super) fn load(
    (states, room): (&mut [ShardState], Room<'_>),
    (id, body): (u64, &mut dyn Read),
    shards: u16,
    stubs: &mut StubFiles,
) -> Result<Cut, NodeError> {
    let mut items = Items::of(body);
    let head = form::head(&mut items)?;
    for state in states.iter_mut() {
        state.stored_at(head.level);
    }
    let mut later = Later::default();
    let mut into = Shards {
        states: &mut *states,
        room,
        count: shards,
        pace: Pace::new(),
    };
    for _ in 0..head.count {
        let length = items.number()?;
        let begun = items.position();
        load_image(&mut items, &mut into, &mut later)?;
        if items.position().checked_sub(begun) != Some(length) {
            return Err(NodeError::SnapshotImage);
        }
    }
    if !items.at_end()? {
        return Err(NodeError::SnapshotImage);
    }
    finish(states, (&head, shards), later, stubs)?;
    Ok(Cut::new(id, head.base, head.count))
}

/// Reads one image.
fn load_image(
    items: &mut Items<'_>,
    into: &mut Shards<'_>,
    later: &mut Later,
) -> Result<(), NodeError> {
    let limits = record_limits()?;
    for _ in 0..items.number()? {
        let begun = items.position();
        let record = items.record(limits)?;
        into.of(&record.partition)?.restore(record);
        into.loaded(items.position().saturating_sub(begun));
    }
    for _ in 0..items.number()? {
        let value = items.shared()?;
        into.of(&value.partition)?.store_shared(
            value.partition,
            value.reference,
            value.bytes,
            value.expires_at,
        );
    }
    for _ in 0..items.number()? {
        later.policies.push(items.policy()?);
    }
    let shard = later.lows.len();
    for _ in 0..items.number()? {
        let (kind, name, value) = items.governed()?;
        if kind == Kind::User.tag() {
            later.users.push((shard, name, value));
            continue;
        }
        into.of(&Partition::parse(&name))?
            .restore_governance(kind, &name, Some(value))
            .map_err(|_| NodeError::SnapshotImage)?;
    }
    later.lows.push(items.number()?);
    for _ in 0..items.number()? {
        let (removal, location) = items.gone()?;
        let listings = later.gone.entry((shard, removal, location)).or_insert(0);
        *listings = listings.saturating_add(1);
    }
    for _ in 0..items.number()? {
        later.holdings.push(items.holding()?);
    }
    for _ in 0..items.number()? {
        later.stored.push(items.stored()?);
    }
    Ok(())
}

fn finish(
    states: &mut [ShardState],
    (head, shards): (&form::Head, u16),
    mut later: Later,
    stubs: &mut StubFiles,
) -> Result<(), NodeError> {
    // Policies and users belong to shard 0 whichever image held them.
    // Releases up to 0.2.16 put a user where its name hashes to, and the next
    // snapshot found it there; what shard 0 has of a user since is newer.
    later.users.sort_by_key(|(shard, ..)| *shard == 0);
    for (_, name, value) in later.users {
        states
            .first_mut()
            .ok_or(NodeError::SnapshotImage)?
            .restore_governance(Kind::User.tag(), &name, Some(value))
            .map_err(|_| NodeError::SnapshotImage)?;
    }
    for (flow_type, generation, policy) in later.policies {
        states
            .first_mut()
            .ok_or(NodeError::SnapshotImage)?
            .restore_policy(&flow_type, generation, &policy)
            .map_err(|_| NodeError::SnapshotImage)?;
    }
    restore_stubs(
        states,
        (head.count, shards),
        (&later.lows, &mut later.gone),
        (stubs, &head.named),
    )?;
    stubs.adopt(&head.named)?;
    for holding in later.holdings {
        state_for(states, &holding.partition, shards)?.restore_holdings(
            holding.partition,
            holding.id,
            &holding.refs,
        );
    }
    for kept in later.stored {
        state_for(states, &kept.partition, shards)?.restore_stored(
            kept.partition,
            kept.id,
            (kept.kept, kept.location),
        );
    }
    Ok(())
}
