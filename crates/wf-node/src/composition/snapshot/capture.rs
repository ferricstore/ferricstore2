//! Taking the shards' images from memory to a snapshot's file (ADR-054):
//! block by block, those past the room in memory over the disk, since what
//! the file begins with is known once every shard has captured.

use std::sync::mpsc;

use wf_storage::snapshot::files::{Gathered, SnapshotFiles};

use crate::supervision::shard::state::Captured;
use crate::supervision::shard::{Capture, Request, image};

use super::super::router::Router;
use super::NodeError;

/// The bytes of images kept in memory until the file is written.
pub(super) const ROOM: usize = usize::MAX;

/// Blocks that wait to be gathered before the shards wait for them.
const AHEAD: usize = 8;

/// Every shard's capture for snapshot `id`, in shard order, after the last
/// snapshot `written`, with the hour of the `oldest` stub file that exists:
/// its image gathered in `images`, each new stub checked to decode.
pub(super) fn capture(
    router: &Router,
    snapshot: (u64, Option<u64>),
    oldest: u64,
    images: &mut Gathered,
) -> Result<Vec<Captured>, NodeError> {
    let shards = router.shards.len();
    let (sender, receiver) = mpsc::channel();
    let (blocks, taken) = mpsc::sync_channel(AHEAD);
    for index in 0..shards {
        let sender = sender.clone();
        let capture = Capture {
            snapshot,
            oldest,
            blocks: blocks.clone(),
            done: Box::new(move |captured| {
                // The snapshot may have failed and stopped listening.
                let _gone = sender.send((index, captured));
            }),
        };
        router.send(index, Request::Capture(Box::new(capture)));
    }
    drop((sender, blocks));
    // Ends once every shard has sent its image, or could not.
    for (shard, block) in taken {
        images.push(usize::from(shard), block)?;
    }
    let mut parts: Vec<Option<Captured>> = (0..shards).map(|_| None).collect();
    for _ in 0..shards {
        let (index, captured) = receiver.recv().map_err(|_| NodeError::Capture)?;
        let captured = captured.map_err(|_| NodeError::Capture)?;
        let decodes = captured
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

/// Writes snapshot `id`: `header`, then each shard's image and its length
/// before it, every image checked to decode.
pub(super) fn write(
    files: &SnapshotFiles,
    id: u64,
    header: &[u8],
    (shards, mut images): (usize, Gathered),
) -> Result<(), NodeError> {
    let begins = u64::try_from(header.len()).map_err(|_| NodeError::Capture)?;
    let length = (0..shards)
        .try_fold(begins, |length, shard| {
            length.checked_add(8)?.checked_add(images.length(shard))
        })
        .ok_or(NodeError::Capture)?;
    let mut writing = files.begin(id, length)?;
    writing.add(header)?;
    for shard in 0..shards {
        writing.add(&images.length(shard).to_be_bytes())?;
        let mut checker = image::Checker::default();
        images.take(shard, |block| {
            if !checker.block(block) {
                return Err(NodeError::SnapshotImage);
            }
            Ok(writing.add(block)?)
        })?;
        if !checker.whole() {
            return Err(NodeError::SnapshotImage);
        }
    }
    Ok(writing.finish()?)
}
