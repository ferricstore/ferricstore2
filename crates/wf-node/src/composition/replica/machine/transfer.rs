//! Snapshot export and install streaming between shards and `SnapshotWrite` /
//! `SnapshotSource` (ADR-018 phase 3, ADR-022).

use std::io::Read;
use std::sync::mpsc::{self, Receiver, Sender, SyncSender};
use std::sync::{Arc, Weak};

use wf_application::commands::queue::ServiceError;
use wf_consensus::group::{NEWEST, OLDEST};
use wf_ports::consensus::log::{Capture, ConsensusLogError, SnapshotSource, SnapshotWrite};

use crate::supervision::shard::state::Exported as Item;
use crate::supervision::shard::{Part as Fed, Request};

use super::super::super::router::Router;
use super::machine_error;

/// Blocks an installing shard is sent ahead of its reading.
const BLOCKS_AHEAD: usize = 16;
/// Blocks an exporting shard sends ahead of the snapshot writer (4 × 256 KiB
/// = 1 MiB per active shard).
const EXPORT_BLOCKS_AHEAD: usize = 4;
/// Shards permitted to allocate export buffers concurrently ahead of
/// `Exported::write_to`, capping peak follower snapshot memory while keeping
/// the next shard pipelined.
const EXPORT_AHEAD: usize = 2;

/// What starts a snapshot that carries its format level: a shard count no
/// node has, so a release from before the gate refuses it whole (ADR-047).
const LEVELLED: u16 = 0;

/// A shard's export: its shard index, its start gate (released `EXPORT_AHEAD`
/// shards ahead), its blocks and parts as they come, then its outcome.
struct ExportPart {
    index: usize,
    go: Option<Sender<()>>,
    arriving: Receiver<Item>,
    /// The format level the shard holds, told before its blocks.
    level: Receiver<u16>,
    answered: Receiver<Result<(), ServiceError>>,
}

/// Each shard's export, in shard order.
pub(super) struct Exported {
    router: Weak<Router>,
    parts: Vec<ExportPart>,
    /// Shards that wrote a new part id or hit a failed Reuse in this attempt
    /// and therefore need `ForgetParts` if the snapshot is not committed.
    dirty: Vec<usize>,
    committed: bool,
}

impl Exported {
    fn mark_dirty(&mut self, index: usize) {
        if self.dirty.last() != Some(&index) {
            self.dirty.push(index);
        }
    }

    fn write_shard(
        &mut self,
        out: &mut dyn SnapshotWrite,
        part: ExportPart,
    ) -> Result<(), ConsensusLogError> {
        for item in part.arriving {
            let track_err = matches!(item, Item::Part(..) | Item::Reuse(..));
            let wrote = write_item(out, item);
            if matches!(wrote, Ok(true)) || (wrote.is_err() && track_err) {
                self.mark_dirty(part.index);
            }
            let _dirty = wrote?;
        }
        part.answered
            .recv()
            .map_err(|_| machine_error("a shard did not answer its export"))?
            .map_err(|error| machine_error(&error.to_string()))
    }
}

/// Enqueues `Request::Export` on every shard at once so each captures the
/// exact state left by proposals applied so far, while gating buffer
/// allocation to [`EXPORT_AHEAD`] shards ahead of `write_to`.
pub(super) fn export(router: &Arc<Router>) -> Exported {
    let parts = (0..router.shards.len())
        .map(|index| {
            let (blocks, arriving) = mpsc::sync_channel(EXPORT_BLOCKS_AHEAD);
            let (go, gate) = mpsc::channel();
            let (outcome, answered) = mpsc::channel();
            let (tell, level) = mpsc::channel();
            let done = Box::new(move |result| {
                // The writer may have stopped waiting.
                drop(outcome.send(result));
            });
            let export = Request::Export {
                blocks,
                gate,
                level: tell,
                done,
            };
            router.send(index, export);
            let go = if index < EXPORT_AHEAD {
                let _sent = go.send(());
                None
            } else {
                Some(go)
            };
            ExportPart {
                index,
                go,
                arriving,
                level,
                answered,
            }
        })
        .collect();
    Exported {
        router: Arc::downgrade(router),
        parts,
        dirty: Vec::new(),
        committed: false,
    }
}

impl Drop for Exported {
    fn drop(&mut self) {
        // Close shard export channels first so any shard still exporting
        // stops before `ForgetParts` runs behind it in FIFO inbox order.
        self.parts.clear();
        if !self.committed
            && !self.dirty.is_empty()
            && let Some(router) = self.router.upgrade()
        {
            for &index in &self.dirty {
                router.send(index, Request::ForgetParts);
            }
        }
    }
}

fn written(error: &std::io::Error) -> ConsensusLogError {
    machine_error(&format!("the snapshot could not be written: {error}"))
}

/// A snapshot's machine bytes: past the oldest format level, [`LEVELLED`] and
/// the level (ADR-047); the shard count (`u16`), then each shard's
/// blocks in shard order, each a `u32` length and its bytes; a shard's
/// finished Flows go in parts (ADR-022), whose bytes are such blocks.
impl Capture for Exported {
    fn write_to(&mut self, out: &mut dyn SnapshotWrite) -> Result<(), ConsensusLogError> {
        let count = u16::try_from(self.parts.len())
            .map_err(|_| machine_error("too many shards for a snapshot"))?;
        // Shard 0 holds the group's level as of the changes the snapshot
        // covers: a level read elsewhere may lag behind them, and the log
        // that raised it goes once this snapshot is adopted.
        let level = self
            .parts
            .first()
            .and_then(|owner| owner.level.recv().ok())
            .ok_or_else(|| machine_error("shard 0 did not tell the format level"))?;
        if level > OLDEST {
            out.write_all(&LEVELLED.to_be_bytes())
                .and_then(|()| out.write_all(&level.to_be_bytes()))
                .map_err(|error| written(&error))?;
        }
        out.write_all(&count.to_be_bytes())
            .map_err(|error| written(&error))?;
        let mut parts = std::mem::take(&mut self.parts).into_iter();
        while let Some(part) = parts.next() {
            if let Some(go) = part.go.as_ref() {
                let _sent = go.send(());
            }
            if let Some(ahead) = parts.as_mut_slice().get_mut(EXPORT_AHEAD.saturating_sub(1))
                && let Some(go) = ahead.go.take()
            {
                let _sent = go.send(());
            }
            self.write_shard(out, part)?;
        }
        Ok(())
    }

    fn committed(mut self: Box<Self>) {
        self.committed = true;
    }
}

/// Writes one item of a shard's export, answering the shard's question.
/// Returns `Ok(true)` when the shard recorded a new part id that must be
/// forgotten if the snapshot is not committed.
fn write_item(out: &mut dyn SnapshotWrite, item: Item) -> Result<bool, ConsensusLogError> {
    match item {
        Item::Block(block) => {
            let length = u32::try_from(block.len())
                .map_err(|_| machine_error("a snapshot block is too large"))?;
            out.write_all(&length.to_be_bytes())
                .and_then(|()| out.write_all(&block))
                .map_err(|error| written(&error))?;
            Ok(false)
        }
        Item::Framed(bytes) => {
            out.write_all(&bytes).map_err(|error| written(&error))?;
            Ok(false)
        }
        Item::Part(bytes, answer) => {
            let id = out.part(&bytes).map_err(|error| written(&error))?;
            // The shard may have stopped waiting.
            let _waited = answer.send(id);
            Ok(id.is_some())
        }
        Item::Reuse(ids, answer) => {
            let mut kept = true;
            for id in ids {
                if !out.reuse(id).map_err(|error| written(&error))? {
                    kept = false;
                    break;
                }
            }
            let _waited = answer.send(kept);
            if kept {
                Ok(false)
            } else {
                Err(machine_error(
                    "a snapshot part an earlier snapshot wrote is gone",
                ))
            }
        }
    }
}

fn block_exceeds_limit() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        "snapshot block exceeds limit",
    )
}

fn read_block(source: &mut dyn Read, remaining: &mut u64) -> std::io::Result<Vec<u8>> {
    let mut length = [0; 4];
    source.read_exact(&mut length)?;
    *remaining = remaining.checked_sub(4).ok_or_else(block_exceeds_limit)?;
    let raw = u32::from_be_bytes(length);
    let len_u64 = u64::from(raw);
    let length = usize::try_from(raw).map_err(|_| block_exceeds_limit())?;
    if len_u64 > *remaining {
        return Err(block_exceeds_limit());
    }
    *remaining = remaining.saturating_sub(len_u64);
    let mut block = Vec::with_capacity(length.min(1024 * 1024));
    source.take(len_u64).read_to_end(&mut block)?;
    if block.len() != length {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "snapshot block truncated",
        ));
    }
    Ok(block)
}

/// Reads one shard's blocks from `source` and passes them to it: its head
/// and the section naming its finished Flows, its hot Flows up to an empty
/// block, its finished Flows up to another (ADR-022), then its trailer.
fn feed(
    source: &mut dyn Read,
    remaining: &mut u64,
    shard: &SyncSender<Fed>,
) -> std::io::Result<()> {
    let stopped = |_| std::io::Error::other("an installing shard stopped");
    for _ in 0..2 {
        let block = read_block(source, remaining)?;
        shard.send(Fed::Block(block)).map_err(stopped)?;
    }
    for _ in 0..2 {
        loop {
            let block = read_block(source, remaining)?;
            let last = block.is_empty();
            shard.send(Fed::Block(block)).map_err(stopped)?;
            if last {
                break;
            }
        }
    }
    let trailer = read_block(source, remaining)?;
    shard.send(Fed::Block(trailer)).map_err(stopped)
}

fn read_u16(source: &mut dyn Read) -> Result<u16, ConsensusLogError> {
    let mut number = [0; 2];
    source
        .read_exact(&mut number)
        .map_err(|error| written(&error))?;
    Ok(u16::from_be_bytes(number))
}

/// The format level a snapshot carries, its shard count, and the header byte
/// count consumed. One this release does not read is refused before any shard
/// is asked.
fn read_start(source: &mut dyn Read) -> Result<(u16, u16, u64), ConsensusLogError> {
    let first = read_u16(source)?;
    if first != LEVELLED {
        return Ok((OLDEST, first, 2));
    }
    let level = read_u16(source)?;
    if level > NEWEST {
        return Err(machine_error(&format!(
            "the snapshot has format level {level} and this release reads up to {NEWEST}: run a newer release"
        )));
    }
    if level <= OLDEST {
        return Err(machine_error(&format!(
            "the snapshot has invalid levelled format level {level} (must exceed {OLDEST})"
        )));
    }
    Ok((level, read_u16(source)?, 6))
}

/// Installs `source` into every shard, reading it once: each shard gives up
/// its Flows, builds its new state from its blocks as they are read
/// (ADR-054), and answers for it once the whole snapshot was read and its
/// check held. After a read that failed, the check included, no shard has
/// any Flow, and every one refuses what it is asked.
pub(super) fn install(
    router: &Router,
    mut source: Box<dyn SnapshotSource>,
) -> Result<(), ConsensusLogError> {
    let total_length = source.length();
    let (level, count, header_bytes) = read_start(&mut *source)?;
    let mut remaining = total_length.saturating_sub(header_bytes);
    if usize::from(count) != router.shards.len() {
        return Err(machine_error(
            "the snapshot does not match this node's shards",
        ));
    }
    let mut shards = Vec::new();
    for index in 0..router.shards.len() {
        let (blocks, arriving) = mpsc::sync_channel(BLOCKS_AHEAD);
        let (outcome, answered) = mpsc::channel();
        let done = Box::new(move |result| {
            // The installer may have stopped waiting.
            drop(outcome.send(result));
        });
        router.send(
            index,
            Request::Install {
                blocks: arriving,
                level,
                done,
            },
        );
        shards.push((blocks, answered));
    }
    let read = shards
        .iter()
        .try_for_each(|(blocks, _)| feed(&mut source, &mut remaining, blocks))
        .and_then(|()| {
            let mut after = [0; 1];
            match source.read(&mut after)? {
                0 => Ok(()),
                _ => Err(std::io::Error::other(
                    "bytes after the snapshot's last shard",
                )),
            }
        });
    let mut outcome = read.map_err(|error| written(&error));
    for (blocks, answered) in shards {
        if outcome.is_ok() && blocks.send(Fed::Commit).is_err() {
            outcome = Err(machine_error("an installing shard stopped"));
        }
        // Dropped without a commit, a shard gives up what it loaded.
        drop(blocks);
        let installed = answered.recv().ok().and_then(Result::ok);
        if outcome.is_ok() && installed.is_none() {
            outcome = Err(machine_error("a shard did not install its image"));
        }
    }
    outcome
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod block_limit_tests {
    use std::io::{Cursor, ErrorKind};

    use super::read_block;

    #[test]
    fn rejects_block_exceeding_remaining_and_truncated_stream() {
        for (raw_len, mut remaining) in [(u32::MAX, 16), (17, 20), (1024, 16)] {
            let bytes = raw_len.to_be_bytes();
            let err = read_block(&mut Cursor::new(&bytes), &mut remaining).err();
            assert_eq!(err.map(|e| e.kind()), Some(ErrorKind::InvalidData));
        }
        let mut body = u32::MAX.to_be_bytes().to_vec();
        body.extend_from_slice(b"short");
        let mut remaining = u64::MAX;
        let err = read_block(&mut Cursor::new(&body), &mut remaining).err();
        assert_eq!(err.map(|e| e.kind()), Some(ErrorKind::UnexpectedEof));
    }
}
