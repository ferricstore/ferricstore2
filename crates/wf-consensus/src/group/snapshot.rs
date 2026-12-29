//! A group's snapshots (ADR-018 phase 3): what the machine captured at an
//! applied position, with that position and the membership then in force.
//!
//! A snapshot is a file in the member's snapshot store, named by its last
//! applied index ([`Stored`]), and is never in memory whole: the machine's
//! capture streams into it, a transfer streams it out, an install streams
//! it into the machine. Its bytes are its metadata's length (`u32`), the
//! metadata (the last applied log id, the membership's log id, each a
//! presence byte and a term, node and index, then the membership) and the
//! machine's bytes. The store keeps the newest adopted one.

use std::io::{self, Read, Write};
use std::sync::{Arc, Mutex, PoisonError};

use openraft::storage::RaftSnapshotBuilder;
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf};
use openraft::{Snapshot, SnapshotMeta, StoredMembership};
use tokio::sync::oneshot;
use wf_ports::consensus::log::{
    Capture as MachineCapture, ConsensusLogError, EntryId, SnapshotSource, SnapshotStore,
};

use super::proposer::Handed;
use super::supplies::Turn;
use super::{Config, codec};

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "malformed group snapshot")
}

fn put_log_id(out: &mut Vec<u8>, log_id: Option<&LogIdOf<Config>>) {
    match log_id.map(codec::entry_id) {
        Some(id) => {
            out.push(1);
            for part in [id.term, id.node, id.index] {
                out.extend_from_slice(&part.to_be_bytes());
            }
        }
        None => out.push(0),
    }
}

fn take_log_id(bytes: &mut &[u8]) -> io::Result<Option<LogIdOf<Config>>> {
    let (&present, rest) = bytes.split_first().ok_or_else(invalid)?;
    *bytes = rest;
    if present == 0 {
        return Ok(None);
    }
    let mut part = || -> io::Result<u64> {
        let (value, rest) = bytes.split_first_chunk::<8>().ok_or_else(invalid)?;
        *bytes = rest;
        Ok(u64::from_be_bytes(*value))
    };
    let id = EntryId {
        term: part()?,
        node: part()?,
        index: part()?,
    };
    Ok(Some(codec::log_id(id)))
}

/// The metadata's bytes.
pub(super) fn meta_bytes(meta: &SnapshotMetaOf<Config>) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    put_log_id(&mut out, meta.last_log_id.as_ref());
    put_log_id(&mut out, meta.last_membership.log_id().as_ref());
    codec::put_membership(&mut out, meta.last_membership.membership())?;
    Ok(out)
}

/// Metadata from its bytes.
pub(super) fn parse_meta(mut bytes: &[u8]) -> io::Result<SnapshotMetaOf<Config>> {
    let last_log_id = take_log_id(&mut bytes)?;
    let membership_log_id = take_log_id(&mut bytes)?;
    let membership = codec::membership(bytes).ok_or_else(invalid)?;
    Ok(SnapshotMeta {
        last_log_id,
        last_membership: StoredMembership::new(membership_log_id, membership),
    })
}

/// A snapshot a member holds: snapshot `id` (its last applied index) in
/// its store, `length` bytes long. Clones name the same file.
#[derive(Clone)]
pub struct Stored {
    store: Arc<dyn SnapshotStore>,
    id: u64,
    length: u64,
}

impl Stored {
    /// Snapshot `id` of `length` bytes in `store`.
    #[must_use]
    pub fn new(store: Arc<dyn SnapshotStore>, id: u64, length: u64) -> Self {
        Self { store, id, length }
    }

    /// Its id: its last applied index.
    #[must_use]
    pub const fn id(&self) -> u64 {
        self.id
    }

    /// Its length in bytes.
    #[must_use]
    pub const fn length(&self) -> u64 {
        self.length
    }

    /// The store that holds it.
    #[must_use]
    pub fn store(&self) -> &Arc<dyn SnapshotStore> {
        &self.store
    }

    /// Reads it from its start, checked as it is read.
    ///
    /// # Errors
    /// The store's refusal or failure.
    pub fn open(&self) -> io::Result<Box<dyn SnapshotSource>> {
        self.store.open(self.id).map_err(io::Error::other)
    }
}

impl std::fmt::Debug for Stored {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "snapshot {} ({} bytes)", self.id, self.length)
    }
}

/// The id a snapshot with `meta` is stored under.
pub(super) fn id_of(meta: &SnapshotMetaOf<Config>) -> u64 {
    meta.last_log_id.map_or(0, |log_id| log_id.index)
}

/// Writes a snapshot's head: its metadata's length and the metadata.
pub(super) fn write_head(out: &mut dyn Write, meta: &SnapshotMetaOf<Config>) -> io::Result<()> {
    let bytes = meta_bytes(meta)?;
    let length = u32::try_from(bytes.len()).map_err(|_| invalid())?;
    out.write_all(&length.to_be_bytes())?;
    out.write_all(&bytes)
}

/// Largest snapshot metadata header accepted when reading a snapshot head
/// (64 MiB): metadata contains only log ids and cluster membership.
const MAX_HEAD_BYTES: usize = 64 * 1024 * 1024;

/// Reads a snapshot's head, leaving `input` at the machine's bytes.
pub(super) fn read_head(input: &mut dyn Read) -> io::Result<SnapshotMetaOf<Config>> {
    let mut length = [0; 4];
    input.read_exact(&mut length)?;
    let length = usize::try_from(u32::from_be_bytes(length)).map_err(|_| invalid())?;
    if length > MAX_HEAD_BYTES {
        return Err(invalid());
    }
    let mut bytes = vec![0; length];
    input.read_exact(&mut bytes)?;
    parse_meta(&bytes)
}

fn other(error: impl std::fmt::Display) -> io::Error {
    io::Error::other(error.to_string())
}

/// Runs blocking snapshot work (file reads and writes) off the runtime
/// that sends the member's heartbeats and votes; work for a store that
/// never `blocks` (ADR-041) runs here, on the task that asks.
pub(super) async fn aside<T: Send + 'static>(
    blocks: bool,
    work: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    if blocks {
        tokio::task::spawn_blocking(work).await.map_err(other)?
    } else {
        work()
    }
}

/// The rounds handed on when a machine was captured (ADR-041): one handed
/// on since may be in what the machine writes, past the position it was
/// captured at.
pub(super) struct Unchanged {
    pub(super) handed: Arc<Handed>,
    pub(super) at: u64,
}

impl Unchanged {
    fn holds(&self) -> bool {
        self.handed.total() == self.at
    }
}

/// Writes `capture` as snapshot `meta` into `store`, finished but not yet
/// adopted; none when a round was handed on while the machine wrote, its
/// sink and capture then dropped unfinished, so the capture's parts are
/// forgotten (ADR-022).
fn store_capture(
    store: &Arc<dyn SnapshotStore>,
    meta: &SnapshotMetaOf<Config>,
    mut capture: Box<dyn MachineCapture>,
    unchanged: &Unchanged,
) -> io::Result<Option<Stored>> {
    let id = id_of(meta);
    let mut sink = store.create(id).map_err(other)?;
    write_head(&mut sink, meta)?;
    // The sink itself, so its parts reach the store (ADR-022).
    capture.write_to(&mut *sink).map_err(other)?;
    if !unchanged.holds() {
        return Ok(None);
    }
    let length = sink.finish().map_err(other)?;
    capture.committed();
    Ok(Some(Stored::new(Arc::clone(store), id, length)))
}

/// A snapshot as the bridge holds it: its metadata and its file.
pub(super) type Held = (SnapshotMetaOf<Config>, Stored);

/// The newest snapshot, shared by the bridge and its builders.
#[derive(Clone, Default)]
pub(super) struct Current {
    held: Arc<Mutex<Option<Held>>>,
    /// Taken to adopt a snapshot. A follower's build may end after it
    /// installed a newer snapshot from the leader (`OpenRaft` ignores the
    /// build then); adopting the build's older one would remove the newer
    /// one the log was purged behind, and the member could not restart.
    adopting: Arc<tokio::sync::Mutex<()>>,
}

impl Current {
    /// The snapshot held, if any.
    pub(super) fn get(&self) -> Option<Held> {
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Holds `held` and, when `adopt`, adopts its file in its store, unless
    /// the snapshot held is newer; returns the one held then.
    pub(super) async fn keep(&self, held: Held, adopt: bool) -> io::Result<Held> {
        let _turn = self.adopting.lock().await;
        let index = |meta: &SnapshotMetaOf<Config>| meta.last_log_id.map(|log_id| log_id.index);
        if let Some(newer) = self.get().filter(|(meta, _)| index(meta) > index(&held.0)) {
            return Ok(newer);
        }
        if adopt {
            let adopted = held.1.clone();
            let blocks = adopted.store.blocks();
            aside(blocks, move || {
                adopted.store.adopt(adopted.id).map_err(other)
            })
            .await?;
        }
        *self.held.lock().unwrap_or_else(PoisonError::into_inner) = Some(held.clone());
        Ok(held)
    }
}

/// Brings the machine's capture, or why it failed.
type Capturing = oneshot::Receiver<Result<Box<dyn MachineCapture>, ConsensusLogError>>;

/// Where a snapshot being built comes from.
pub(super) enum Source {
    /// The machine, captured at the applied position `meta` names, with the
    /// rounds handed on then, and the room it takes while it is written.
    Machine(Capturing, Unchanged, Turn),
    /// A snapshot another member took, already stored here.
    Offered(Stored),
}

/// A snapshot being built.
pub(crate) struct Capture {
    pub(super) meta: SnapshotMetaOf<Config>,
    pub(super) source: Option<Source>,
    pub(super) store: Arc<dyn SnapshotStore>,
    pub(super) current: Current,
}

impl Capture {
    /// Writes the machine's capture, once `receiver` brings it, into the
    /// store; none when a round was handed on while the machine wrote.
    async fn written(
        &self,
        receiver: Capturing,
        unchanged: Unchanged,
    ) -> io::Result<Option<Stored>> {
        let capture = receiver.await.map_err(other)?.map_err(other)?;
        let store = Arc::clone(&self.store);
        let meta = self.meta.clone();
        aside(store.blocks(), move || {
            store_capture(&store, &meta, capture, &unchanged)
        })
        .await
    }

    /// The snapshot held, as built again: `OpenRaft` takes it for no newer
    /// one. When none is held yet, returns an empty default snapshot so
    /// `OpenRaft` clears `building_snapshot` instead of halting its core.
    fn held(&self) -> SnapshotOf<Config, Stored> {
        let (meta, snapshot) = self.current.get().unwrap_or_else(|| {
            (
                SnapshotMeta::default(),
                Stored::new(Arc::clone(&self.store), 0, 0),
            )
        });
        Snapshot { meta, snapshot }
    }
}

impl RaftSnapshotBuilder<Config> for Capture {
    type SnapshotData = Stored;

    /// The snapshot built, adopted and held; or, when a newer one was
    /// installed while it was built, that one. A machine that took a round
    /// while it wrote builds nothing, and the snapshot held stays.
    async fn build_snapshot(&mut self) -> Result<SnapshotOf<Config, Stored>, io::Error> {
        let stored = match self.source.take().ok_or_else(invalid)? {
            Source::Machine(receiver, unchanged, turn) => {
                let written = self.written(receiver, unchanged).await?;
                drop(turn);
                let Some(stored) = written else {
                    return Ok(self.held());
                };
                stored
            }
            Source::Offered(stored) => stored,
        };
        let held = (self.meta.clone(), stored);
        let (meta, snapshot) = self.current.keep(held, true).await?;
        Ok(Snapshot { meta, snapshot })
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, Cursor};
    use std::sync::Arc;

    use openraft::SnapshotMeta;
    use wf_ports::consensus::log::SnapshotStore;

    use super::super::testing::Nonblocking;
    use super::{Capture, Current, MAX_HEAD_BYTES, read_head};

    #[test]
    fn read_head_rejects_oversized_length_without_allocating() {
        for raw in [
            u32::try_from(MAX_HEAD_BYTES.saturating_add(1)).unwrap_or(u32::MAX),
            u32::MAX,
        ] {
            let mut input = Cursor::new(raw.to_be_bytes());
            let err = read_head(&mut input);
            assert!(
                matches!(err, Err(ref e) if e.kind() == io::ErrorKind::InvalidData),
                "expected InvalidData for length {raw}, got {err:?}"
            );
        }
    }

    #[test]
    fn capture_held_returns_default_snapshot_when_current_is_none() {
        let store: Arc<dyn SnapshotStore> = Arc::new(Nonblocking::new());
        let capture = Capture {
            meta: SnapshotMeta::default(),
            source: None,
            store,
            current: Current::default(),
        };
        let snapshot = capture.held();
        assert_eq!(snapshot.meta, SnapshotMeta::default());
        assert_eq!(snapshot.snapshot.id(), 0);
        assert_eq!(snapshot.snapshot.length(), 0);
    }
}
