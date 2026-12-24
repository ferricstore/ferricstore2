//! A shard's part of a snapshot (ADR-013).

use std::sync::mpsc::SyncSender;

use wf_application::commands::queue::ServiceError;

use super::super::super::completer::Finish;
use super::super::Done;
use super::super::command::{Logged, RoundLog};
use super::super::state::{Captured, Piece, ShardState};

/// Encode the shard's records for a snapshot and log its marker.
pub(crate) struct Capture {
    /// The snapshot's id, and the last snapshot written.
    pub(crate) snapshot: (u64, Option<u64>),
    /// The hour of the oldest stub file that exists (ADR-021).
    pub(crate) oldest: u64,
    /// Takes the pieces of the capture, with the shard's index, as they come
    /// (ADR-054): the shard waits while it is full.
    pub(crate) pieces: SyncSender<(u16, Piece)>,
    /// Takes what the snapshot says beside the image once the marker is
    /// durable, so stubs name durable images only (ADR-016).
    pub(crate) done: Done<Captured>,
}

impl Capture {
    pub(super) fn of(
        self,
        state: &mut ShardState,
        (index, now): (u16, u64),
        log: &mut RoundLog,
    ) -> Finish {
        let Self {
            snapshot,
            oldest,
            pieces,
            done,
        } = self;
        let captured = state.capture(now, (snapshot, oldest), &mut |piece| {
            pieces.send((index, piece)).is_ok()
        });
        log.push(Logged::Marker {
            snapshot: snapshot.0,
            shard: index,
        });
        Finish::boxed(move |durable| {
            done(durable.and_then(|()| captured.ok_or(ServiceError::Unavailable)));
        })
    }
}
