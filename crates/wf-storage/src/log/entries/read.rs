//! Concurrent entry reads (ADR-018, ADR-024): resident and substituted entries
//! are served under a shared `RwLock` read guard without blocking appends or
//! other readers; evicted entries are read back from their group log blocks
//! only after dropping the `State` guard, using a separate single-block cache.
//! An entry the log keeps that cannot be read back fails the read, with the
//! entries before it: a read is never short for any reason but that its range
//! reaches past the log, or its byte budget ends it.

use std::collections::VecDeque;
use std::fmt::Display;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use wf_ports::consensus::log::ConsensusLogError;

use super::super::group::{GroupLog, Position};
use super::codec::{self, Record};
use super::kept::{Disk, Kept, State};
use super::{EntryBytes, EntryId, EntryLog, ReadFailed};

/// Number of decoded cold blocks retained in [`BlockCache`].
const BLOCK_CACHE_SLOTS: usize = 8;

/// Records decoded from one group log block, shared across readers.
type CachedBlock = Vec<Vec<u8>>;

/// Initial reservation cap for budgeted reads where `range` may span far more
/// entries than `max_bytes` allows.
const BUDGETED_RESERVE_CAP: usize = 512;

#[derive(Default)]
struct CacheState {
    /// Cached blocks, oldest first (up to [`BLOCK_CACHE_SLOTS`]).
    slots: VecDeque<((u64, u64), Arc<CachedBlock>)>,
    /// Bumped on `clear` and `evict_before` so an in-flight miss never
    /// reinserts a block invalidated while disk I/O was running.
    generation: u64,
}

/// Bounded multi-slot cache for cold block reads, kept outside `State` and
/// unlocked across disk I/O so concurrent cold readers never serialize.
#[derive(Default)]
pub(super) struct BlockCache {
    inner: Mutex<CacheState>,
}

impl BlockCache {
    /// Drops all cached cold blocks (used on truncation or log close).
    pub(super) fn clear(&self) {
        let mut cache = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        cache.slots.clear();
        cache.generation = cache.generation.wrapping_add(1);
    }

    /// Drops cached cold blocks from purged segments below `min_segment`.
    pub(super) fn evict_before(&self, min_segment: u64) {
        let mut cache = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        cache
            .slots
            .retain(|((segment, _), _)| *segment >= min_segment);
        cache.generation = cache.generation.wrapping_add(1);
    }

    /// Returns the decoded records of the block at `position`, performing disk
    /// I/O without holding the cache mutex on a miss.
    fn block(
        &self,
        id: EntryId,
        position: Position,
        log: &GroupLog,
    ) -> Result<Arc<CachedBlock>, ConsensusLogError> {
        let key = (position.segment, position.offset);
        let generation = {
            let cache = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some((_, records)) = cache.slots.iter().find(|(cached, _)| *cached == key) {
                return Ok(Arc::clone(records));
            }
            cache.generation
        };
        let records = Arc::new(
            log.read_block(position.segment, position.offset)
                .map_err(|error| unreadable(id, error))?,
        );
        let mut cache = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if cache.generation == generation && !cache.slots.iter().any(|(cached, _)| *cached == key) {
            if cache.slots.len() >= BLOCK_CACHE_SLOTS {
                drop(cache.slots.pop_front());
            }
            cache.slots.push_back((key, Arc::clone(&records)));
        }
        Ok(records)
    }
}

fn decode_entry(
    id: EntryId,
    index: u32,
    records: &CachedBlock,
) -> Result<EntryBytes, ConsensusLogError> {
    let record = usize::try_from(index)
        .ok()
        .and_then(|at| records.get(at))
        .ok_or_else(|| unreadable(id, "its block holds fewer records"))?;
    match codec::decode(record) {
        Some(Record::Entry(read, bytes)) if read == id => Ok(EntryBytes::from_vec(bytes)),
        Some(Record::Entry(..)) => Err(unreadable(id, "its record holds another entry")),
        _ => Err(unreadable(id, "its record is not an entry")),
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
    /// The kept entries with indexes in `range`, in order. A range past the
    /// last entry, or reaching back before the first one kept, answers the
    /// entries kept: that is a short answer, not a failure.
    ///
    /// # Errors
    /// [`ReadFailed`] when a kept entry in `range` cannot be read back from
    /// its block (ADR-024), with the entries before it.
    pub fn entries(&self, range: Range<u64>) -> Result<Vec<(EntryId, EntryBytes)>, ReadFailed> {
        self.read_range(range, None, None)
    }

    /// Kept entries in `range` up to `max_bytes` (taking at least one entry
    /// when `range` is non-empty, with the last entry allowed to cross
    /// `max_bytes`); an entry past that point is not read, so it cannot
    /// fail the read.
    ///
    /// # Errors
    /// [`ReadFailed`] when an entry the read takes cannot be read back,
    /// with the entries before it.
    pub fn entries_budgeted(
        &self,
        range: Range<u64>,
        max_bytes: usize,
    ) -> Result<Vec<(EntryId, EntryBytes)>, ReadFailed> {
        self.read_range(range, Some(max_bytes), None)
    }

    /// Kept entries in `range`, substituting `stub` for any entry from `node`
    /// whose bytes begin with `stub` (without cloning stored payloads or
    /// reading evicted entries back from disk).
    ///
    /// # Errors
    /// [`ReadFailed`] when an entry that is not substituted cannot be read
    /// back, with the entries before it.
    pub fn entries_substituting(
        &self,
        range: Range<u64>,
        node: u64,
        stub: &EntryBytes,
    ) -> Result<Vec<(EntryId, EntryBytes)>, ReadFailed> {
        self.read_range(range, None, Some((node, stub)))
    }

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
    /// the block cache, keeping the last block locally so consecutive entries
    /// from the same block skip `BlockCache`'s mutex.
    pub(super) fn resolve(
        &self,
        mut ready: Vec<(EntryId, EntryBytes)>,
        pending: Vec<Pending>,
    ) -> Result<Vec<(EntryId, EntryBytes)>, ReadFailed> {
        ready.reserve(pending.len());
        let mut local: Option<(u64, u64, Arc<CachedBlock>)> = None;
        for item in pending {
            let id = item.id();
            let error = match self.resolve_pending(item, &mut local) {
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

    fn resolve_pending(
        &self,
        item: Pending,
        local: &mut Option<(u64, u64, Arc<CachedBlock>)>,
    ) -> Result<(EntryId, EntryBytes), ConsensusLogError> {
        match item {
            Pending::Ready(id, bytes) => Ok((id, bytes)),
            Pending::Cold(id, position) => {
                let position =
                    position.ok_or_else(|| unreadable(id, "its block was never written"))?;
                let hit = matches!(
                    local,
                    Some((seg, off, _)) if *seg == position.segment && *off == position.offset
                );
                if !hit {
                    let fetched = self.block.block(id, position, &self.log)?;
                    *local = Some((position.segment, position.offset, fetched));
                }
                let Some((_, _, records)) = local.as_ref() else {
                    return Err(unreadable(id, "block cache entry missing"));
                };
                Ok((id, decode_entry(id, position.index, records)?))
            }
        }
    }
}
