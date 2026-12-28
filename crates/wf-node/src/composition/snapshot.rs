//! Taking and loading node snapshots (ADR-013).
//!
//! A snapshot body names its version, its shards and the stub files it needs,
//! then holds each shard's image (`form`). Taking one rotates the log, asks
//! every shard to capture (each logs its marker), appends the new stubs, each
//! checked to decode, to their stub files and syncs them, writes the file,
//! checking that every image decodes, then removes the log
//! segments, snapshots and stub files before it. No image is in memory whole
//! on the way out (`capture`) or in (`load`, ADR-054). Snapshot ids only
//! grow: the next id is taken before any marker is logged, and on open it
//! starts above every marker in the log, so markers of a failed attempt are
//! never mistaken for a written snapshot.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use wf_storage::backup::{BackupError, Links};
use wf_storage::cold::ColdStore;
use wf_storage::log::GroupLog;
use wf_storage::snapshot::files::stubs::StubFiles;
use wf_storage::snapshot::files::{SnapshotError, SnapshotFiles};

use crate::supervision::shard::state::Captured;

use super::NodeError;
use super::replay::Cut;
use super::router::Router;

mod capture;
pub(crate) mod form;
mod keep;
mod load;
mod restore;
mod schedule;

use capture::{capture, write};
use form::encode_header;
pub(crate) use keep::Keep;
pub(super) use load::{Room, newest};
pub(crate) use schedule::Backoff;

struct Progress {
    next: u64,
    base: u64,
    /// The last snapshot written, so a capture knows whether the stubs it
    /// handed over last time were written.
    written: Option<u64>,
    /// When the last snapshot since the node opened was in place.
    last: Option<schedule::Last>,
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
                last: None,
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
        let (id, start) = (progress.next, Instant::now());
        progress.next = id.saturating_add(1);
        let base = self.log.rotate()?;
        // Cold files unused from here on may still be named by a capture.
        let begun = self.cold.snapshot_begins();
        // A stub that left stays listed as gone while its file can be named.
        let oldest = oldest_hour(&progress.stubs);
        let shards = router.shards.len();
        let after = (id, progress.written);
        let within = (&self.files, &mut progress.stubs, router.pressure.room());
        let captured = capture(router, after, oldest, within).and_then(|(captured, images)| {
            let named = named(&mut progress.stubs, &captured)?;
            Ok((captured, images, named))
        });
        let (captured, images, named) = match captured {
            Ok(captured) => captured,
            Err(error) => {
                progress.stubs.abandon();
                return Err(error);
            }
        };
        let written = encode_header(base, &named, &captured)
            .and_then(|header| write(&self.files, id, &header, (shards, images)));
        match written {
            Ok(()) => {}
            Err(NodeError::Snapshot(SnapshotError::Unsynced)) => {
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
                return Err(error);
            }
        }
        progress.written = Some(id);
        progress.base = base;
        // However it was asked for, a snapshot in place ends the waits.
        self.reset_waits(router);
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
        self.files.remove_before(id)?;
        progress.last = Some(schedule::Last {
            log: self.log.durable_end(),
            end: Instant::now(),
            took: start.elapsed(),
        });
        if holding && held.is_ok() {
            self.keep.iter().for_each(|keep| keep.starts(base));
        }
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

/// Syncs the stub files, every shard's new stubs appended; returns those the
/// snapshot names: of every hour from the earliest removal any shard has
/// scheduled.
fn named(stubs: &mut StubFiles, captured: &[Captured]) -> Result<Vec<(u64, u64)>, NodeError> {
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

#[cfg(test)]
mod tests;
