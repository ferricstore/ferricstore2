//! Taking and loading node snapshots (ADR-013).
//!
//! A snapshot body is a version byte, the shard count, the base segment,
//! the stub files it names (ADR-021: a `u64` count, then each one's removal
//! hour and length), then each shard's image as a `u64` length and bytes.
//! Taking one rotates the log, asks every shard to capture (each logs its
//! marker), checks that every image and new stub decodes, appends the new
//! stubs to their stub files and syncs them, writes the file, then removes
//! the log segments, snapshots and stub files before it. Snapshot ids only
//! grow: the next id is taken before any marker is logged, and on open it
//! starts above every marker in the log, so markers of a failed attempt are
//! never mistaken for a written snapshot.

use std::collections::HashSet;
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use wf_application::commands::queue::Partition;
use wf_storage::cold::ColdStore;
use wf_storage::cold::Location;
use wf_storage::log::GroupLog;
use wf_storage::snapshot::files::SnapshotFiles;
use wf_storage::snapshot::files::stubs::StubFiles;

use crate::supervision::shard::Request;
use crate::supervision::shard::image;
use crate::supervision::shard::state::{Captured, ShardState};

use super::NodeError;
use super::replay::Cut;
use super::router::{Router, shard_index};

/// Version 16 images (values in the value codec's form, attached
/// references, the references Flows hold and payload references; audit
/// gaps G5, G9, G10, G16)
/// carry each Flow's fields beyond its record (with the
/// policy-indexed names it was written under, term payloads, effects, the
/// governance ledger and kept value versions) and each shard's governance
/// records, its history (with timeout and rewind extras), the shard's
/// shared values, its Flow type policies (ADR-014) and the stubs of its
/// finished Flows on disk (ADR-016); version 17 names the kept value
/// versions on disk of running Flows (ADR-016 phase D); version 18 names
/// stub files instead of holding every stub (ADR-021).
const VERSION: u8 = 18;

struct Progress {
    next: u64,
    base: u64,
    /// The last snapshot written, so a capture knows whether the stubs it
    /// handed over last time were written.
    written: Option<u64>,
    stubs: StubFiles,
}

/// The node's snapshot files and when the next snapshot is due.
pub(crate) struct Snapshots {
    files: SnapshotFiles,
    log: Arc<GroupLog>,
    /// Unused cold files wait for a snapshot that no longer names them.
    cold: Arc<ColdStore>,
    every: u64,
    progress: Mutex<Progress>,
}

/// A snapshot body's parts.
struct Body<'a> {
    count: u16,
    base: u64,
    /// Stub files, as removal hour and length.
    named: Vec<(u64, u64)>,
    images: Vec<&'a [u8]>,
}

fn number(rest: &[u8]) -> Option<(u64, &[u8])> {
    let (number, rest) = rest.split_first_chunk::<8>()?;
    Some((u64::from_be_bytes(*number), rest))
}

fn parse(body: &[u8]) -> Option<Body<'_>> {
    let (&version, rest) = body.split_first()?;
    let (count, rest) = rest.split_first_chunk::<2>()?;
    let count = u16::from_be_bytes(*count);
    let (base, rest) = number(rest)?;
    let (files, mut rest) = number(rest)?;
    let mut named = Vec::new();
    for _ in 0..files {
        let (hour, after) = number(rest)?;
        let (length, after) = number(after)?;
        named.push((hour, length));
        rest = after;
    }
    let mut images = Vec::with_capacity(usize::from(count));
    for _ in 0..count {
        let (length, after) = number(rest)?;
        let (image, after) = after.split_at_checked(usize::try_from(length).ok()?)?;
        images.push(image);
        rest = after;
    }
    (version == VERSION && rest.is_empty() && count > 0).then_some(Body {
        count,
        base,
        named,
        images,
    })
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

/// Loads snapshot `id` into `states`, routing each record by partition, and
/// names its stub files in `stubs`.
pub(crate) fn load(
    states: &mut [ShardState],
    (id, body): (u64, &[u8]),
    shards: u16,
    stubs: &mut StubFiles,
) -> Result<Cut, NodeError> {
    let Body {
        count,
        base,
        named,
        images,
    } = parse(body).ok_or(NodeError::SnapshotImage)?;
    let decoded = images
        .into_iter()
        .map(|bytes| image::decode(bytes).ok_or(NodeError::SnapshotImage))
        .collect::<Result<Vec<_>, _>>()?;
    let mut lows = Vec::with_capacity(decoded.len());
    let mut gone = HashSet::new();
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
        super::replay::restore_keys(states, decoded.keys, shards)?;
        lows.push(decoded.listed.low);
        gone.extend(decoded.listed.gone);
        after.push((decoded.holdings, decoded.stored));
    }
    restore_stubs(states, (count, shards), (&lows, &gone), (stubs, &named))?;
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

/// Restores every stub of the named stub files except those gone: removed
/// before the earliest removal their shard (by the snapshot's `count`) had
/// scheduled, or listed as gone (ADR-021).
fn restore_stubs(
    states: &mut [ShardState],
    (count, shards): (u16, u16),
    (lows, gone): (&[u64], &HashSet<(u64, Location)>),
    (stubs, named): (&StubFiles, &[(u64, u64)]),
) -> Result<(), NodeError> {
    for &(hour, length) in named {
        let chunks = stubs.read(hour, length)?.ok_or(NodeError::SnapshotImage)?;
        for chunk in chunks {
            let entries = image::listed::decode_chunk(&chunk).ok_or(NodeError::SnapshotImage)?;
            for stub in entries {
                restore_stub(states, (count, shards), (lows, gone), stub)?;
            }
        }
    }
    Ok(())
}

fn restore_stub(
    states: &mut [ShardState],
    (count, shards): (u16, u16),
    (lows, gone): (&[u64], &HashSet<(u64, Location)>),
    stub: image::StubImage,
) -> Result<(), NodeError> {
    let low = shard_index(&stub.partition, count)
        .and_then(|index| lows.get(index))
        .ok_or(NodeError::SnapshotImage)?;
    if stub.removal < *low {
        return Ok(());
    }
    let state = state_for(states, &stub.partition, shards)?;
    if gone.contains(&(stub.removal, stub.location)) {
        // Still in a named file: listed as gone again.
        state.stub_gone(stub.removal, stub.location);
    } else {
        state.restore_stub(stub).ok_or(NodeError::SnapshotImage)?;
    }
    Ok(())
}

impl Snapshots {
    /// `next` is the next snapshot id; `base` the segment the log starts at;
    /// `stubs` the stub files the loaded snapshot named.
    pub(crate) fn new(
        (files, stubs): (SnapshotFiles, StubFiles),
        (log, cold): (Arc<GroupLog>, Arc<ColdStore>),
        every: u64,
        next: u64,
        base: u64,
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
        }
    }

    /// Whether the log moved `every` segments past the last snapshot.
    fn due(&self) -> bool {
        let progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
        self.every > 0 && self.log.current_segment() >= progress.base.saturating_add(self.every)
    }

    /// Takes a snapshot when one is due and the node still runs.
    pub(crate) fn check(&self, router: &Weak<Router>) {
        if !self.due() {
            return;
        }
        if let Some(router) = router.upgrade() {
            // A failed snapshot leaves the log as it was; the next check
            // tries again.
            match self.take(&router) {
                Ok(id) => tracing::info!("snapshot {id} taken"),
                Err(error) => tracing::warn!("a snapshot failed: {error}"),
            }
        }
    }

    /// Takes a snapshot; returns its id.
    pub(crate) fn take(&self, router: &Router) -> Result<u64, NodeError> {
        let mut progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
        let id = progress.next;
        progress.next = id.saturating_add(1);
        let base = self.log.rotate()?;
        // Cold files unused from here on may still be named by a capture.
        let begun = self.cold.snapshot_begins();
        let captured = capture(router, id, progress.written)?;
        let named = match stage(&mut progress.stubs, &captured) {
            Ok(named) => named,
            Err(error) => {
                progress.stubs.abandon();
                return Err(error);
            }
        };
        let count = u16::try_from(captured.len()).map_err(|_| NodeError::Capture)?;
        let mut header = vec![VERSION];
        header.extend_from_slice(&count.to_be_bytes());
        header.extend_from_slice(&base.to_be_bytes());
        let files = u64::try_from(named.len()).map_err(|_| NodeError::Capture)?;
        header.extend_from_slice(&files.to_be_bytes());
        for (hour, length) in &named {
            header.extend_from_slice(&hour.to_be_bytes());
            header.extend_from_slice(&length.to_be_bytes());
        }
        let lengths: Vec<[u8; 8]> = captured
            .iter()
            .map(|part| u64::try_from(part.image.len()).map(u64::to_be_bytes))
            .collect::<Result<_, _>>()
            .map_err(|_| NodeError::Capture)?;
        let mut parts: Vec<&[u8]> = vec![&header];
        for (length, part) in lengths.iter().zip(&captured) {
            parts.push(length);
            parts.push(&part.image);
        }
        if let Err(error) = self.files.write(id, &parts) {
            progress.stubs.abandon();
            return Err(error.into());
        }
        progress.written = Some(id);
        progress.base = base;
        // A stub file not deleted now is tried again after the next one.
        let _deleted = progress.stubs.written(&named);
        self.log.remove_before(base)?;
        self.files.remove_before(id)?;
        if let Some(begun) = begun {
            // A file not deleted now is tried again after the next one.
            drop(self.cold.snapshot_written(begun));
        }
        Ok(id)
    }

    /// After open: removes what a loaded snapshot made redundant, in case a
    /// crash came between writing it and removing them.
    pub(crate) fn tidy(&self, cut: &Cut) -> Result<(), NodeError> {
        self.log.remove_before(cut.base)?;
        self.files.remove_before(cut.id)?;
        Ok(())
    }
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
/// snapshot `written`, each image and new stub checked to decode.
fn capture(router: &Router, id: u64, written: Option<u64>) -> Result<Vec<Captured>, NodeError> {
    let shards = router.shards.len();
    let (sender, receiver) = mpsc::channel();
    for index in 0..shards {
        let sender = sender.clone();
        router.send(
            index,
            Request::Capture {
                snapshot: (id, written),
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
        let decodes = image::decode(&captured.image).is_some()
            && captured
                .chunks
                .iter()
                .all(|(_, chunk)| image::listed::decode_chunk(chunk).is_some());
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
