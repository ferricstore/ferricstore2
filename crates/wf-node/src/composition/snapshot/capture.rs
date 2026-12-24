//! Taking the shards' images from memory to a snapshot's file (ADR-054):
//! block by block, those past the room in memory over the disk, since what
//! the file begins with is known once every shard has captured. New stubs go
//! to their stub files as they come. With little room the shards take turns.

use std::sync::mpsc::{self, SyncSender};

use wf_storage::snapshot::files::stubs::StubFiles;
use wf_storage::snapshot::files::{Gathered, SnapshotFiles};

use crate::supervision::shard::image::cut::BLOCK;
use crate::supervision::shard::state::{Captured, Piece};
use crate::supervision::shard::{Capture, Done, Request, image};

use super::super::router::Router;
use super::NodeError;

/// Pieces that wait to be gathered before the shards wait for them.
const AHEAD: usize = 8;
/// What a shard that captures takes: the block in hand, one that waits, one
/// being gathered and one that is gone but not yet given back.
const EACH: usize = 4 * (BLOCK + BLOCK / 4);

/// How many of `shards` shards capture at once with `room` bytes of memory
/// for the snapshot, and how many bytes of their images stay in it.
fn shares(room: usize, shards: usize) -> (usize, usize) {
    let together = (room >> 1)
        .checked_div(EACH)
        .unwrap_or(0)
        .clamp(1, shards.max(1));
    (together, room.saturating_sub(together.saturating_mul(EACH)))
}

/// Every shard's capture for snapshot `id`, in shard order, after the last
/// snapshot `written`, with the hour of the `oldest` stub file that exists,
/// and their images, gathered in `room` bytes of memory; their new stubs are
/// appended to `stubs`.
pub(super) fn capture(
    router: &Router,
    snapshot: (u64, Option<u64>),
    oldest: u64,
    (files, stubs, room): (&SnapshotFiles, &mut StubFiles, usize),
) -> Result<(Vec<Captured>, Gathered), NodeError> {
    let shards = router.shards.len();
    let (together, held) = shares(room, shards);
    let mut images = files.gather(shards, held);
    let captured = in_turns(
        (shards, together),
        (&mut images, stubs),
        |index, pieces, done| {
            let capture = Capture {
                snapshot,
                oldest,
                pieces,
                done,
            };
            router.send(index, Request::Capture(Box::new(capture)));
        },
    )?;
    Ok((captured, images))
}

/// Asks `shards` shards for their capture, `together` at a time: each takes
/// memory for its blocks and answers nothing else meanwhile. Their images are
/// gathered in `images`, and their new stubs, each checked to decode, appended
/// to `stubs`.
fn in_turns(
    (shards, together): (usize, usize),
    (images, stubs): (&mut Gathered, &mut StubFiles),
    mut ask: impl FnMut(usize, SyncSender<(u16, Piece)>, Done<Captured>),
) -> Result<Vec<Captured>, NodeError> {
    let mut captured = Vec::with_capacity(shards);
    let all: Vec<usize> = (0..shards).collect();
    for turn in all.chunks(together.max(1)) {
        let (pieces, taken) = mpsc::sync_channel(together.min(AHEAD));
        let mut answers = Vec::with_capacity(turn.len());
        for index in turn {
            let (sender, answer) = mpsc::channel();
            let done = Box::new(move |captured| {
                // The snapshot may have failed and stopped listening.
                let _gone = sender.send(captured);
            });
            ask(*index, pieces.clone(), done);
            answers.push(answer);
        }
        drop(pieces);
        // Ends once every shard of the turn has sent its image, or could not.
        for (shard, piece) in taken {
            match piece {
                Piece::Image(block) => images.push(usize::from(shard), block)?,
                Piece::Stubs(hour, chunk) if image::listed::validate_chunk(&chunk) => {
                    stubs.append(hour, &chunk)?;
                }
                Piece::Stubs(..) => return Err(NodeError::SnapshotImage),
            }
        }
        for answer in answers {
            let Ok(Ok(answered)) = answer.recv() else {
                return Err(NodeError::Capture);
            };
            captured.push(answered);
        }
    }
    Ok(captured)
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

#[cfg(test)]
mod tests;
