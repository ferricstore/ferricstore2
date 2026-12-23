//! Taking and loading node snapshots (ADR-013).
//!
//! A snapshot body names its version, its shards and the stub files it needs,
//! then holds each shard's image (`form`). Taking one rotates the log, asks
//! every shard to capture (each logs its marker), checks that every image and
//! new stub decodes, appends the new stubs to their stub files and syncs
//! them, writes the file, then removes the log segments, snapshots and stub
//! files before it. Snapshot ids only grow: the next id is taken before any
//! marker is logged, and on open it starts above every marker in the log, so
//! markers of a failed attempt are never mistaken for a written snapshot.

use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};

use wf_application::commands::queue::Partition;
use wf_storage::backup::{BackupError, Links};
use wf_storage::cold::ColdStore;
use wf_storage::log::GroupLog;
use wf_storage::snapshot::files::stubs::StubFiles;
use wf_storage::snapshot::files::{SnapshotError, SnapshotFiles};

use crate::supervision::shard::Request;
use crate::supervision::shard::image;
use crate::supervision::shard::state::{Captured, ShardState};

use super::NodeError;
use super::replay::Cut;
use super::router::{Router, shard_index};

pub(crate) mod form;
mod keep;
mod restore;
mod schedule;

use form::{Body, encode_header, parse};
pub(crate) use keep::Keep;
use restore::{Gone, restore_stubs};
pub(crate) use schedule::Backoff;

struct Progress {
    next: u64,
    base: u64,
    /// The last snapshot written, so a capture knows whether the stubs it
    /// handed over last time were written.
    written: Option<u64>,
    stubs: StubFiles,
}

/// A snapshot in place.
pub(crate) struct Taken {
    pub(crate) id: u64,
    /// The segment its log starts at.
    pub(crate) base: u64,
    /// Whether its files are held for a base.
    pub(crate) held: Result<(), BackupError>,
}

/// The node's snapshot files and when the next snapshot is due.
pub(crate) struct Snapshots {
    files: SnapshotFiles,
    log: Arc<GroupLog>,
    /// Unused cold files wait for a snapshot that no longer names them.
    cold: Arc<ColdStore>,
    every: u64,
    progress: Mutex<Progress>,
    /// How long after a failed snapshot the next is tried.
    backoff: Mutex<Backoff>,
    /// The log a backup still needs, when there is one (ADR-049).
    keep: Option<Arc<Keep>>,
}

fn state_for<'a>(
    states: &'a mut [ShardState],
    partition: &Partition,
    shards: u16,
) -> Result<&'a mut ShardState, NodeError> {
    shard_index(partition, shards)
        .and_then(|index| states.get_mut(index))
        .ok_or(NodeError::SnapshotImage)
}

/// Loads the newest snapshot of `files`, if there is one.
pub(super) fn newest(
    files: &SnapshotFiles,
    states: &mut [ShardState],
    shards: u16,
    stubs: &mut StubFiles,
) -> Result<Option<Cut>, NodeError> {
    let Some((id, body)) = files.newest()? else {
        stubs.adopt(&[])?;
        return Ok(None);
    };
    load(states, (id, &body), shards, stubs).map(Some)
}

/// Loads snapshot `id` into `states`, routing each record by partition, and
/// names its stub files in `stubs`.
pub(crate) fn load(
    states: &mut [ShardState],
    (id, body): (u64, &[u8]),
    shards: u16,
    stubs: &mut StubFiles,
) -> Result<Cut, NodeError> {
    let Body {
        level,
        count,
        base,
        named,
        images,
    } = parse(body).ok_or(NodeError::SnapshotImage)?;
    for state in states.iter_mut() {
        state.stored_at(level);
    }
    let decoded = images
        .into_iter()
        .map(|bytes| image::decode(bytes).ok_or(NodeError::SnapshotImage))
        .collect::<Result<Vec<_>, _>>()?;
    let mut lows = Vec::with_capacity(decoded.len());
    let mut gone = Gone::new();
    let mut after = Vec::with_capacity(decoded.len());
    for decoded in decoded {
        for value in decoded.shared {
            state_for(states, &value.partition, shards)?.store_shared(
                value.partition,
                value.reference,
                value.bytes,
                value.expires_at,
            );
        }
        // Policies belong to shard 0 whichever image held them.
        for (flow_type, generation, policy) in decoded.policies {
            states
                .first_mut()
                .ok_or(NodeError::SnapshotImage)?
                .restore_policy(&flow_type, generation, &policy)
                .map_err(|_| NodeError::SnapshotImage)?;
        }
        for (kind, name, value) in decoded.governance {
            state_for(states, &Partition::parse(&name), shards)?
                .restore_governance(kind, &name, Some(value))
                .map_err(|_| NodeError::SnapshotImage)?;
        }
        for restored in decoded.records {
            state_for(states, &restored.partition, shards)?.restore(restored);
        }
        let shard = lows.len();
        lows.push(decoded.listed.low);
        for (removal, location) in decoded.listed.gone {
            let listings = gone.entry((shard, removal, location)).or_insert(0);
            *listings = listings.saturating_add(1);
        }
        after.push((decoded.holdings, decoded.stored));
    }
    restore_stubs(states, (count, shards), (&lows, &mut gone), (stubs, &named))?;
    stubs.adopt(&named)?;
    for (holdings, stored) in after {
        for holding in holdings {
            state_for(states, &holding.partition, shards)?.restore_holdings(
                holding.partition,
                holding.id,
                &holding.refs,
            );
        }
        for kept in stored {
            state_for(states, &kept.partition, shards)?.restore_stored(
                kept.partition,
                kept.id,
                (kept.kept, kept.location),
            );
        }
    }
    Ok(Cut::new(id, base, count))
}

impl Snapshots {
    /// `next` is the next snapshot id; `base` the segment the log starts at;
    /// `stubs` the stub files the loaded snapshot named.
    pub(crate) fn new(
        (files, stubs): (SnapshotFiles, StubFiles),
        (log, cold): (Arc<GroupLog>, Arc<ColdStore>),
        every: u64,
        (next, base): (u64, u64),
        keep: Option<Arc<Keep>>,
    ) -> Self {
        Self {
            files,
            log,
            cold,
            every,
            progress: Mutex::new(Progress {
                next,
                base,
                written: None,
                stubs,
            }),
            backoff: Mutex::new(Backoff::default()),
            keep,
        }
    }

    /// Takes a snapshot; returns its id.
    pub(crate) fn take(&self, router: &Router) -> Result<u64, NodeError> {
        self.taking(router, None).map(|taken| taken.id)
    }

    /// Takes a snapshot, its files held by `links` for a base when given.
    fn taking(&self, router: &Router, links: Option<&mut Links>) -> Result<Taken, NodeError> {
        let mut progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
        let id = progress.next;
        progress.next = id.saturating_add(1);
        let base = self.log.rotate()?;
        // Cold files unused from here on may still be named by a capture.
        let begun = self.cold.snapshot_begins();
        // A stub that left stays listed as gone while its file can be named.
        let oldest = oldest_hour(&progress.stubs);
        let captured = capture(router, id, (progress.written, oldest))?;
        let named = match stage(&mut progress.stubs, &captured) {
            Ok(named) => named,
            Err(error) => {
                progress.stubs.abandon();
                return Err(error);
            }
        };
        let (header, lengths) = match encode_header(base, &named, &captured) {
            Ok(encoded) => encoded,
            Err(error) => {
                progress.stubs.abandon();
                return Err(error);
            }
        };
        let mut parts: Vec<&[u8]> = vec![&header];
        for (length, part) in lengths.iter().zip(&captured) {
            parts.push(length);
            parts.push(&part.image);
        }
        match self.files.write(id, &parts) {
            Ok(()) => {}
            Err(SnapshotError::Unsynced) => {
                // In place, and perhaps durable: a crash leaves it or the
                // one before as the newest, so the stub files keep what it
                // names, the log and the older snapshots stay, and the
                // shards keep its stubs written.
                progress.stubs.keep();
                progress.written = Some(id);
                return Err(SnapshotError::Unsynced.into());
            }
            Err(error) => {
                progress.stubs.abandon();
                return Err(error.into());
            }
        }
        progress.written = Some(id);
        progress.base = base;
        // However it was asked for, a snapshot in place ends the waits.
        self.reset_waits();
        if let Some(begun) = begun {
            // A file not deleted now is tried again after the next one.
            drop(self.cold.snapshot_written(begun));
        }
        // Held before anything it replaces goes, and before the next one.
        let holding = links.is_some();
        let held = links.map_or(Ok(()), |links| {
            self.hold(links, id, &named, &progress.stubs)
        });
        // A stub file not deleted now is deleted when the node opens next.
        let _deleted = progress.stubs.written(&named);
        self.trim(base)?;
        if holding && held.is_ok() {
            self.keep.iter().for_each(|keep| keep.starts(base));
        }
        self.files.remove_before(id)?;
        Ok(Taken { id, base, held })
    }

    /// After open: removes what a loaded snapshot made redundant, in case a
    /// crash came between writing it and removing them.
    pub(crate) fn tidy(&self, cut: &Cut) -> Result<(), NodeError> {
        self.trim(cut.base)?;
        self.files.remove_before(cut.id)?;
        Ok(())
    }
}

/// The hour of the oldest stub file that exists (`u64::MAX` when none does):
/// a stub that left from an earlier hour sits in no file a snapshot can name.
fn oldest_hour(stubs: &StubFiles) -> u64 {
    stubs.lengths().into_keys().next().unwrap_or(u64::MAX)
}

/// Appends every shard's new stubs to their stub files and syncs them;
/// returns the stub files the snapshot names: those of every hour from
/// the earliest removal any shard has scheduled.
fn stage(stubs: &mut StubFiles, captured: &[Captured]) -> Result<Vec<(u64, u64)>, NodeError> {
    for part in captured {
        for (hour, chunk) in &part.chunks {
            stubs.append(*hour, chunk)?;
        }
    }
    stubs.sync()?;
    let from = captured
        .iter()
        .map(|part| part.low_hour)
        .min()
        .unwrap_or(u64::MAX);
    Ok(stubs
        .lengths()
        .into_iter()
        .filter(|(hour, _)| *hour >= from)
        .collect())
}

/// Every shard's capture for snapshot `id`, in shard order, after the last
/// snapshot `written`, with the hour of the `oldest` stub file that exists,
/// each image and new stub checked to decode.
fn capture(
    router: &Router,
    id: u64,
    (written, oldest): (Option<u64>, u64),
) -> Result<Vec<Captured>, NodeError> {
    let shards = router.shards.len();
    let (sender, receiver) = mpsc::channel();
    for index in 0..shards {
        let sender = sender.clone();
        router.send(
            index,
            Request::Capture {
                snapshot: (id, written),
                oldest,
                done: Box::new(move |captured| {
                    // The snapshot may have failed and stopped listening.
                    let _gone = sender.send((index, captured));
                }),
            },
        );
    }
    drop(sender);
    let mut parts: Vec<Option<Captured>> = (0..shards).map(|_| None).collect();
    for _ in 0..shards {
        let (index, captured) = receiver.recv().map_err(|_| NodeError::Capture)?;
        let captured = captured.map_err(|_| NodeError::Capture)?;
        let decodes = image::validate(&captured.image)
            && captured
                .chunks
                .iter()
                .all(|(_, chunk)| image::listed::validate_chunk(chunk));
        if !decodes {
            return Err(NodeError::SnapshotImage);
        }
        *parts.get_mut(index).ok_or(NodeError::Capture)? = Some(captured);
    }
    parts
        .into_iter()
        .map(|part| part.ok_or(NodeError::Capture))
        .collect()
}

#[cfg(test)]
mod tests;
