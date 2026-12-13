//! Concurrent entry reads (ADR-018, ADR-024): resident and substituted entries
//! are served under a shared `RwLock` read guard without blocking appends or
//! other readers; evicted entries are read back from their group log blocks
//! only after dropping the `State` guard, using a separate single-block cache.

use std::ops::Range;
use std::sync::{Mutex, PoisonError};

use super::super::group::{GroupLog, Position};
use super::codec::{self, Record};
use super::kept::{Disk, Kept, State};
use super::{EntryBytes, EntryId, EntryLog};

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

    fn read_entry(&self, id: EntryId, position: Position, log: &GroupLog) -> Option<EntryBytes> {
        let mut guard = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        let key = (position.segment, position.offset);
        if guard.as_ref().is_none_or(|(read, _)| *read != key) {
            let records = log.read_block(position.segment, position.offset).ok()?;
            *guard = Some((key, records));
        }
        let (_, records) = guard.as_ref()?;
        let record = records.get(usize::try_from(position.index).ok()?)?;
        match codec::decode(record)? {
            Record::Entry(read, bytes) if read == id => Some(EntryBytes::from_vec(bytes)),
            _ => None,
        }
    }
}

enum Pending {
    Ready(EntryId, EntryBytes),
    Cold(EntryId, Position),
}

enum Picked {
    Ready(EntryId, EntryBytes),
    Cold(EntryId, Position, usize),
}

fn pick_entry(kept: &Kept, substitute: Option<(u64, &EntryBytes)>) -> Option<Picked> {
    if let Some((node, stub)) = substitute
        && kept.id.node == node
        && kept.matches_prefix(stub.as_slice())
    {
        return Some(Picked::Ready(kept.id, stub.clone()));
    }
    if let Some(bytes) = &kept.bytes {
        return Some(Picked::Ready(kept.id, bytes.clone()));
    }
    match kept.disk {
        Disk::At(position) => Some(Picked::Cold(kept.id, position, kept.len)),
        Disk::Batch(..) => None,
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
        let Some(picked) = pick_entry(kept, substitute) else {
            break;
        };
        taken_count = taken_count.saturating_add(1);
        match picked {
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
    /// Reads kept entries in `range` under one shared `State` read lock; if
    /// any entry in the slice was evicted to disk, drops the `State` guard
    /// first and resolves cold entries via [`BlockCache`].
    pub(super) fn read_range(
        &self,
        range: Range<u64>,
        max_bytes: Option<usize>,
        substitute: Option<(u64, &EntryBytes)>,
    ) -> Vec<(EntryId, EntryBytes)> {
        let (mut ready, pending) = {
            let state = self.read_state();
            collect_snapshot(&state, range, max_bytes, substitute)
        };
        if pending.is_empty() {
            return ready;
        }
        ready.reserve(pending.len());
        for item in pending {
            let Some(entry) = self.resolve_pending(item) else {
                break;
            };
            ready.push(entry);
        }
        ready
    }

    fn resolve_pending(&self, item: Pending) -> Option<(EntryId, EntryBytes)> {
        match item {
            Pending::Ready(id, bytes) => Some((id, bytes)),
            Pending::Cold(id, position) => {
                Some((id, self.block.read_entry(id, position, &self.log)?))
            }
        }
    }
}
