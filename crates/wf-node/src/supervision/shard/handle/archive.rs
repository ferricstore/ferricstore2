//! The archive's requests to a shard (ADR-068): what waits for a pack, where
//! those Flows are, the removal of those a stored pack has, the return of one,
//! the mark on one that is erased, and, on shard 0, which packs there are and whether the node shows them.

use std::collections::BTreeMap;
use std::sync::Arc;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::archive::erase::OnNode;
use wf_application::commands::flow::archive::read::Span;
use wf_application::commands::queue::ServiceError;

use super::super::super::completer::Finish;
use super::super::super::packs::Packs;
use super::super::Done;
use super::super::command::RoundLog;
use super::super::state::archive::{Ends, Most, Packed, Restore, Taken, Value, Waiting};
use super::super::state::{PackChange, Parts, ShardState, Unread};

/// One request of the archiver, or of who reads packs.
pub(crate) enum ArchiveOp {
    /// What waits here, by class.
    Waiting {
        done: Done<BTreeMap<String, Waiting>>,
    },
    /// The first Flows that wait for `class` after `after`, up to `most`.
    Take {
        class: String,
        after: Option<Ends>,
        most: Most,
        done: Done<Vec<Taken>>,
    },
    /// Reads the values these references name, those that are not gone.
    Values {
        refs: Vec<Vec<u8>>,
        done: Done<Result<Vec<Value>, Unread>>,
    },
    /// Removes those of these Flows that are still what a stored pack has.
    Remove { packed: Vec<Packed>, done: Done<()> },
    /// Changes which packs there are, on shard 0.
    Pack {
        change: Box<PackChange>,
        done: Done<()>,
    },
    /// Takes a Flow of a pack back, for a client, while `packs` still has that
    /// pack; what `FLOW.GET` tells of it then.
    Restore {
        restore: Box<Restore>,
        packs: Arc<Packs>,
        done: Done<Term>,
    },
    /// Has the Flow under this key, which was erased from the packs, not archived,
    /// if it finished in that time; what there is of it.
    Erase {
        erased: Box<(Parts, Span)>,
        done: Done<Option<OnNode>>,
    },
    /// Tells the node's retention once each pack stored before is shown, on
    /// shard 0.
    Ready { done: Done<u64> },
}

impl ArchiveOp {
    /// The Flows it changes and the values it reads.
    pub(crate) const fn weight(&self) -> usize {
        match self {
            Self::Remove { packed, .. } => packed.len(),
            Self::Values { refs, .. } => refs.len(),
            Self::Waiting { .. }
            | Self::Take { .. }
            | Self::Pack { .. }
            | Self::Restore { .. }
            | Self::Erase { .. }
            | Self::Ready { .. } => 1,
        }
    }

    pub(in super::super) fn fail(self, error: ServiceError) {
        match self {
            Self::Waiting { done } => done(Err(error)),
            Self::Take { done, .. } => done(Err(error)),
            Self::Values { done, .. } => done(Err(error)),
            Self::Restore { done, .. } => done(Err(error)),
            Self::Erase { done, .. } => done(Err(error)),
            Self::Ready { done } => done(Err(error)),
            Self::Remove { done, .. } | Self::Pack { done, .. } => done(Err(error)),
        }
    }
}

/// Decides one request; its answer waits until what it rests on is durable.
pub(super) fn handle(
    state: &mut ShardState,
    now: u64,
    op: ArchiveOp,
    log: &mut RoundLog,
) -> Finish {
    match op {
        ArchiveOp::Waiting { done } => {
            let waiting = state.waiting();
            Finish::boxed(move |durable| done(durable.map(|()| waiting)))
        }
        ArchiveOp::Take {
            class,
            after,
            most,
            done,
        } => {
            let taken = state.take_aside(&class, after, most);
            Finish::boxed(move |durable| done(durable.map(|()| taken)))
        }
        ArchiveOp::Values { refs, done } => {
            let values = state.values_of(now, refs);
            Finish::boxed(move |durable| done(durable.map(|()| values)))
        }
        ArchiveOp::Remove { packed, done } => {
            log.extend(state.remove_packed(now, packed));
            Finish::boxed(done)
        }
        ArchiveOp::Pack { change, done } => {
            let (result, change) = state.change_pack(*change);
            log.extend(change);
            Finish::boxed(move |durable| done(durable.and(result)))
        }
        ArchiveOp::Restore {
            restore,
            packs,
            done,
        } => {
            // An erase may have taken it out of its pack since that was read.
            let pack = std::str::from_utf8(&restore.pack);
            let restored = if pack.is_ok_and(|pack| packs.is_stored(pack)) {
                state.restore_packed(now, &restore)
            } else {
                Err(ServiceError::Busy)
            };
            let told = restored.map(|(told, change)| {
                log.extend(Some(change));
                told
            });
            Finish::boxed(move |durable| done(durable.and(told)))
        }
        ArchiveOp::Erase { erased, done } => {
            let there = state.erase_here(&erased.0, erased.1);
            let there = there.map(|(there, change)| {
                log.extend(change);
                there
            });
            Finish::boxed(move |durable| done(durable.and(there)))
        }
        ArchiveOp::Ready { done } => {
            let retention_ms = state.retention_ms();
            Finish::boxed(move |durable| done(durable.map(|()| retention_ms)))
        }
    }
}
