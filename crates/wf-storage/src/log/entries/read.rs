//! Concurrent entry reads (ADR-018, ADR-024): resident and substituted entries
//! are served under a shared `RwLock` read guard without blocking appends or
//! other readers; evicted entries are read back from their group log blocks
//! only after dropping the `State` guard, using a separate single-block cache.
//! An entry the log keeps that cannot be read back fails the read, with the
//! entries before it: a read is never short for any reason but that its range
//! reaches past the log, or its byte budget ends it.

use std::fmt::Display;
use std::ops::Range;
use std::sync::{Mutex, PoisonError};

use wf_ports::consensus::log::ConsensusLogError;

use super::super::group::{GroupLog, Position};
use super::codec::{self, Record};
use super::kept::{Disk, Kept, State};
use super::{EntryBytes, EntryId, EntryLog, ReadFailed};

/// A block read back: its segment and offset, and its records.
type CachedBlock = ((u64, u64), Vec<Vec<u8>>);

/// Initial reservation cap for budgeted reads where `range` may span far more
/// entries than `max_bytes` allows.
const BUDGETED_RESERVE_CAP: usize = 512;

/// Single-block cache for sequential cold reads, kept outside `State` so disk
/// I/O never holds the `State` lock.
#[derive(Default)]
pub(super) struct BlockCache {
    last: Mutex<Option<CachedBlock>>,
}

impl BlockCache {
    /// Drops any cached cold block (used on truncation or log close).
    pub(super) fn clear(&self) {
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }

    /// Drops the cached cold block if it came from a purged segment.
    pub(super) fn evict_before(&self, min_segment: u64) {
        let mut guard = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        if guard
            .as_ref()
            .is_some_and(|((segment, _), _)| *segment < min_segment)
        {
            *guard = None;
        }
    }

    /// The bytes of entry `id` from its block at `position`.
    fn read_entry(
        &self,
        id: EntryId,
        position: Position,
        log: &GroupLog,
    ) -> Result<EntryBytes, ConsensusLogError> {
        let mut guard = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        let key = (position.segment, position.offset);
        if guard.as_ref().is_none_or(|(read, _)| *read != key) {
            let records = log
                .read_block(position.segment, position.offset)
                .map_err(|error| unreadable(id, error))?;
            *guard = Some((key, records));
        }
        let record = guard
            .as_ref()
            .zip(usize::try_from(position.index).ok())
            .and_then(|((_, records), at)| records.get(at))
            .ok_or_else(|| unreadable(id, "its block holds fewer records"))?;
        match codec::decode(record) {
            Some(Record::Entry(read, bytes)) if read == id => Ok(EntryBytes::from_vec(bytes)),
            Some(Record::Entry(..)) => Err(unreadable(id, "its record holds another entry")),
            _ => Err(unreadable(id, "its record is not an entry")),
        }
    }
}

/// Why entry `id` cannot be read back, for the failure of a read.
fn unreadable(id: EntryId, cause: impl Display) -> ConsensusLogError {
    ConsensusLogError::new(format!(
        "entry {} of term {} cannot be read back from the log: {cause}",
        id.index, id.term
    ))
}

/// An entry still to resolve once the `State` guard is dropped.
pub(super) enum Pending {
    Ready(EntryId, EntryBytes),
    /// Not in memory: read from its block. No position means the log never
    /// saw its batch written; the entry was dropped from memory with none,
    /// which eviction never does, so the read fails rather than skips it.
    Cold(EntryId, Option<Position>),
}

impl Pending {
    fn id(&self) -> EntryId {
        match self {
            Self::Ready(id, _) | Self::Cold(id, _) => *id,
        }
    }
}

enum Picked {
    Ready(EntryId, EntryBytes),
    Cold(EntryId, Option<Position>, usize),
}

fn pick_entry(kept: &Kept, substitute: Option<(u64, &EntryBytes)>) -> Picked {
    if let Some((node, stub)) = substitute
        && kept.id.node == node
        && kept.matches_prefix(stub.as_slice())
    {
        return Picked::Ready(kept.id, stub.clone());
    }
    if let Some(bytes) = &kept.bytes {
        return Picked::Ready(kept.id, bytes.clone());
    }
    match kept.disk {
        Disk::At(position) => Picked::Cold(kept.id, Some(position), kept.len),
        // Not in memory and not written: it cannot be read, and is said so.
        Disk::Batch(..) => Picked::Cold(kept.id, None, kept.len),
    }
}

fn collect_snapshot(
    state: &State,
    range: Range<u64>,
    max_bytes: Option<usize>,
    substitute: Option<(u64, &EntryBytes)>,
) -> (Vec<(EntryId, EntryBytes)>, Vec<Pending>) {
    let Some(first) = state.entries.front().map(|kept| kept.id.index) else {
        return (Vec::new(), Vec::new());
    };
    let skip = usize::try_from(range.start.saturating_sub(first)).unwrap_or(usize::MAX);
    let count = range.end.saturating_sub(range.start.max(first));
    let end = skip
        .saturating_add(usize::try_from(count).unwrap_or(usize::MAX))
        .min(state.entries.len());
    if skip >= end {
        return (Vec::new(), Vec::new());
    }
    let planned = end.saturating_sub(skip);
    let initial_cap = if max_bytes.is_some() {
        planned.min(BUDGETED_RESERVE_CAP)
    } else {
        planned
    };
    let mut ready = Vec::new();
    let mut pending = Vec::new();
    let mut taken_count = 0_usize;
    let mut taken_bytes = 0_usize;
    for at in skip..end {
        let Some(kept) = state.entries.get(at) else {
            break;
        };
        if max_bytes.is_some_and(|limit| taken_count > 0 && taken_bytes >= limit) {
            break;
        }
        taken_count = taken_count.saturating_add(1);
        match pick_entry(kept, substitute) {
            Picked::Ready(id, bytes) => {
                taken_bytes = taken_bytes.saturating_add(bytes.len());
                push_ready(&mut ready, &mut pending, initial_cap, id, bytes);
            }
            Picked::Cold(id, position, len) => {
                taken_bytes = taken_bytes.saturating_add(len);
                if pending.capacity() == 0 {
                    pending.reserve(end.saturating_sub(at));
                }
                pending.push(Pending::Cold(id, position));
            }
        }
    }
    (ready, pending)
}

fn push_ready(
    ready: &mut Vec<(EntryId, EntryBytes)>,
    pending: &mut Vec<Pending>,
    initial_cap: usize,
    id: EntryId,
    bytes: EntryBytes,
) {
    if pending.is_empty() {
        if ready.capacity() == 0 {
            ready.reserve(initial_cap);
        }
        ready.push((id, bytes));
    } else {
        pending.push(Pending::Ready(id, bytes));
    }
}

impl EntryLog {
    /// Reads kept entries in `range`: those in memory under one shared
    /// `State` read lock, then, with the guard dropped, those evicted to
    /// disk. An entry that cannot be read back ends the read with a
    /// [`ReadFailed`] holding the entries before it.
    pub(super) fn read_range(
        &self,
        range: Range<u64>,
        max_bytes: Option<usize>,
        substitute: Option<(u64, &EntryBytes)>,
    ) -> Result<Vec<(EntryId, EntryBytes)>, ReadFailed> {
        let (ready, pending) = self.collect(range, max_bytes, substitute);
        self.resolve(ready, pending)
    }

    /// The entries in memory in `range` up to its first evicted one, and
    /// every entry after it still to resolve.
    pub(super) fn collect(
        &self,
        range: Range<u64>,
        max_bytes: Option<usize>,
        substitute: Option<(u64, &EntryBytes)>,
    ) -> (Vec<(EntryId, EntryBytes)>, Vec<Pending>) {
        let state = self.read_state();
        collect_snapshot(&state, range, max_bytes, substitute)
    }

    /// Reads back the evicted entries of `pending` after `ready`, through
    /// the block cache.
    pub(super) fn resolve(
        &self,
        mut ready: Vec<(EntryId, EntryBytes)>,
        pending: Vec<Pending>,
    ) -> Result<Vec<(EntryId, EntryBytes)>, ReadFailed> {
        ready.reserve(pending.len());
        for item in pending {
            let id = item.id();
            let error = match self.resolve_pending(item) {
                Ok(entry) => {
                    ready.push(entry);
                    continue;
                }
                Err(error) => error,
            };
            // A purge or a truncation took the entry while this read
            // went on: it is gone, not unreadable. A prefix purge before
            // any entry was emitted skips the purged prefix so remaining
            // kept entries are still returned; once entries were emitted
            // (or on a suffix truncation), the read ends contiguously.
            let state = self.read_state();
            if state.holds(id) {
                return Err(ReadFailed {
                    prefix: ready,
                    error,
                });
            }
            if state.is_purged(id) && ready.is_empty() {
                continue;
            }
            break;
        }
        Ok(ready)
    }

    fn resolve_pending(&self, item: Pending) -> Result<(EntryId, EntryBytes), ConsensusLogError> {
        match item {
            Pending::Ready(id, bytes) => Ok((id, bytes)),
            Pending::Cold(id, position) => {
                let position =
                    position.ok_or_else(|| unreadable(id, "its block was never written"))?;
                Ok((id, self.block.read_entry(id, position, &self.log)?))
            }
        }
    }
}
