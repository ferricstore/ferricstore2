//! What the cold writer answers a shard (ADR-016), on its way there.

use std::sync::{Arc, mpsc};

use wf_storage::cold::ColdStore;

use super::super::super::inbox::ShardInbox;
use super::super::kept::Moved;
use super::super::placed::Moving;
use super::Cold;
use super::settle::Ack;

/// What the cold writer answers a shard: finished Flows' images, or kept
/// versions (ADR-016 phase D), now durable.
pub(in super::super) enum Answer {
    Cold(Vec<Ack>),
    Kept(Vec<Moved>),
    Placed(Vec<Moving>),
}

pub(in super::super) fn add_release(releases: &mut Vec<(u64, u64)>, file: u64) {
    if let Some((_, count)) = releases.iter_mut().find(|(id, _)| *id == file) {
        *count = count.saturating_add(1);
    } else {
        releases.push((file, 1));
    }
}

fn release_answer(store: &ColdStore, answer: Answer) {
    let mut releases = Vec::new();
    match answer {
        Answer::Cold(acks) => {
            for ack in acks {
                add_release(&mut releases, ack.location.file);
            }
        }
        Answer::Kept(moved) => {
            for location in moved.into_iter().filter_map(|item| item.location) {
                add_release(&mut releases, location.file);
            }
        }
        Answer::Placed(moved) => {
            for location in moved.into_iter().filter_map(|item| item.location) {
                add_release(&mut releases, location.file);
            }
        }
    }
    if !releases.is_empty() {
        drop(store.release_batch(&releases));
    }
}

/// An [`Answer`] that releases its cold-store holds on drop unless taken by
/// its shard, preventing refcount leaks if the shard drops its receiver with
/// buffered answers unread.
pub(in super::super) struct HeldAnswer {
    store: Arc<ColdStore>,
    answer: Option<Answer>,
    bytes: usize,
}

impl HeldAnswer {
    /// The answer to a batch of `bytes`.
    pub(in super::super) fn new(store: Arc<ColdStore>, answer: Answer, bytes: usize) -> Self {
        Self {
            store,
            answer: Some(answer),
            bytes,
        }
    }

    /// The bytes of the batch it answers.
    pub(in super::super) const fn bytes(&self) -> usize {
        self.bytes
    }

    pub(in super::super) fn take(mut self) -> Option<Answer> {
        self.answer.take()
    }
}

impl Drop for HeldAnswer {
    fn drop(&mut self) {
        if let Some(answer) = self.answer.take() {
            release_answer(&self.store, answer);
        }
    }
}

impl Cold {
    /// The bytes that may follow those on their way to the cold writer.
    pub(in super::super) fn room(&self) -> usize {
        self.placing
            .pressure()
            .sending()
            .saturating_sub(self.sending)
    }

    /// Notes a batch of `bytes` as on its way; the call that sends its answer
    /// back to the shard, as a [`HeldAnswer`] so that one dropped or unread
    /// releases its cold holds.
    pub(in super::super) fn sending(&mut self, bytes: usize) -> impl FnOnce(Answer) + Send + use<> {
        self.in_flight = self.in_flight.saturating_add(1);
        self.sending = self.sending.saturating_add(bytes);
        let sender = self.acks.0.clone();
        let wake = self.wake.clone();
        let store = Arc::clone(&self.store);
        move |answer| deliver_answer(&sender, wake, HeldAnswer::new(store, answer, bytes))
    }
}

/// Sends the answer to a cold batch back to its shard and wakes it.
pub(in super::super) fn deliver_answer(
    sender: &mpsc::Sender<HeldAnswer>,
    wake: Option<Arc<ShardInbox>>,
    held: HeldAnswer,
) {
    if sender.send(held).is_ok()
        && let Some(inbox) = wake
    {
        inbox.wake_cold();
    }
}
