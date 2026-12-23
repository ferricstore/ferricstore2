//! Count and discovery reads across the shards (ADR-014 step 11): a read
//! of one partition goes to the shard that owns it; a read of the auto
//! buckets goes to every shard, and the parts are joined into one reply.

use std::sync::atomic::Ordering;
use std::sync::{Arc, mpsc};

use wf_application::commands::flow::Term;
use wf_application::commands::flow::info::{self, Read, Scope, Tally};
use wf_application::commands::queue::{Reply, ServiceError};

use crate::supervision::shard::Request;

use super::gather::ItemGather;
use super::router::{Router, WakeMask};
use super::{NodeError, QueueNode};

impl QueueNode {
    /// How many Flows wait, now or for their time, and how many are leased.
    #[must_use]
    pub fn flows(&self) -> (u64, u64) {
        let shards = self.router.iter().flat_map(|router| router.shards.iter());
        shards.fold((0, 0), |(waiting, leased), shard| {
            let summary = &shard.summary;
            (
                summary
                    .ready
                    .load(Ordering::Acquire)
                    .saturating_add(waiting),
                summary
                    .leased
                    .load(Ordering::Acquire)
                    .saturating_add(leased),
            )
        })
    }

    /// Verifies every cold file reference held across all shards (finished
    /// Flow stubs, placed big values and kept replaced value versions),
    /// checking file existence, CRC32 checksums and stub image decoding.
    /// Returns the total number of finished Flows verified on disk.
    ///
    /// # Errors
    /// [`NodeError::Stopped`] when the node is stopping, or
    /// [`NodeError::Cold`] when any referenced cold file or record is missing,
    /// corrupt or fails to decode.
    pub fn verify_cold(&self) -> Result<u64, NodeError> {
        let router = self.router.as_ref().ok_or(NodeError::Stopped)?;
        let shards = router.shards.len();
        let (sender, receiver) = mpsc::channel();
        let mut wakes = WakeMask::default();
        for index in 0..shards {
            let sender = sender.clone();
            router.send_deferred(
                index,
                Request::VerifyCold {
                    done: Box::new(move |result| {
                        let _sent = sender.send(result);
                    }),
                },
                &mut wakes,
            );
        }
        router.flush_wakes(&mut wakes);
        drop(sender);
        let mut finished = 0_u64;
        for _ in 0..shards {
            let count = receiver
                .recv()
                .map_err(|_| NodeError::Stopped)?
                .map_err(|error| match error {
                    ServiceError::Unavailable => NodeError::Stopped,
                    _ => NodeError::Cold,
                })?;
            finished = finished.saturating_add(count);
        }
        Ok(finished)
    }
}

/// Answers `read` from the shards it covers.
pub(super) fn read(router: &Router, read: Read, reply: Reply<Term>) {
    if let Scope::Partition(partition) = &read.scope {
        let index = router.route(partition);
        let read = Arc::new(read);
        let answer = Arc::clone(&read);
        router.send(
            index,
            Request::Read {
                read,
                done: Box::new(move |result: Result<Tally, ServiceError>| {
                    reply(result.map(|tally| info::reply(&answer, tally)));
                }),
            },
        );
        return;
    }
    let count = router.shards.len();
    let read = Arc::new(read);
    let answer = Arc::clone(&read);
    let gather = Arc::new(ItemGather::new(
        count,
        count,
        Box::new(move |parts: Result<Vec<Tally>, ServiceError>| {
            reply(parts.and_then(|parts| {
                parts
                    .into_iter()
                    .reduce(Tally::merge)
                    .map(|tally| info::reply(&answer, tally))
                    .ok_or(ServiceError::Unavailable)
            }));
        }),
    ));
    let mut wakes = WakeMask::default();
    for index in 0..count {
        let part = Arc::clone(&gather);
        router.send_deferred(
            index,
            Request::Read {
                read: Arc::clone(&read),
                done: Box::new(move |result: Result<Tally, ServiceError>| {
                    part.part(result.map(|tally| vec![(index, tally)]));
                }),
            },
            &mut wakes,
        );
    }
    router.flush_wakes(&mut wakes);
}
