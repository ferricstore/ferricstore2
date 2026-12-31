//! Routes requests to shard threads and splits claims over them.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use wf_application::commands::queue::{Partition, ServiceError, shard_for_slot};
use wf_consensus::group::{Passing, Reader};
use wf_storage::cold::ColdStore;

use crate::supervision::packs::Packs;
use crate::supervision::pressure::Pressure;
use crate::supervision::shard::level::Active;
use crate::supervision::shard::role::Role;
use crate::supervision::shard::state::tally::Counted;
use crate::supervision::shard::{Request, ShardSender, ShardSummary};
use crate::supervision::waiters::Waiters;
use crate::supervision::workers::Workers;

mod holders;
mod split;
pub(crate) use split::{first_round_shares, peek_shares};

/// The node's connection to one shard thread.
pub(crate) struct ShardLink {
    pub(crate) requests: ShardSender,
    pub(crate) summary: Arc<ShardSummary>,
    /// What the shard did since the node opened (ADR-051).
    pub(crate) counted: Arc<Counted>,
}

/// Set of shards whose wakeup (`Thread::unpark`) was deferred during a
/// pipelined dispatch burst; zero heap allocations for `<= 64` shards.
#[derive(Default)]
pub(crate) struct WakeMask {
    low: u64,
    high: Vec<usize>,
}

impl WakeMask {
    fn mark(&mut self, index: usize) {
        if let Some(bit) = 1_u64.checked_shl(u32::try_from(index).unwrap_or(u32::MAX)) {
            self.low |= bit;
        } else if !self.high.contains(&index) {
            self.high.push(index);
        }
    }
}

/// Cache-line-isolated per-thread claim-turn counter stripe.
#[repr(align(64))]
pub(crate) struct TurnStripe(AtomicUsize);

const TURN_STRIPES: usize = 16;

/// Allocates 16 cache-line-isolated claim-turn stripes seeded `0..16` so
/// concurrent Tokio workers start on distinct shards without bouncing one
/// shared atomic cache line.
pub(crate) fn new_turn_stripes() -> Box<[TurnStripe; TURN_STRIPES]> {
    Box::new(std::array::from_fn(|index| {
        TurnStripe(AtomicUsize::new(index))
    }))
}

/// Every shard, and the waiter thread. Dropping the last reference closes the
/// shards' request inboxes.
#[repr(C)]
pub(crate) struct Router {
    /// Turns claims take to start sharing their limit at another shard
    /// (audit gap G25). Placed first ahead of the 64-byte-aligned `access`
    /// field so concurrent claimers never false-share `claim_turn` with
    /// read-mostly routing state or `Arc` reference counts.
    pub(crate) claim_turn: AtomicUsize,
    /// The users and the password thread (ADR-030).
    pub(crate) access: super::access::Access,
    pub(crate) shards: Vec<ShardLink>,
    pub(crate) shard_count: u16,
    /// Striped cache-line-padded claim-turn counters indexed by caller stack
    /// region so concurrent worker threads avoid bouncing one atomic line.
    pub(crate) turn_stripes: Box<[TurnStripe; TURN_STRIPES]>,
    /// Precomputed auto-bucket (`0..=255`) -> shard index table for O(1) routing.
    pub(crate) auto_shard: [u16; 256],
    pub(crate) waiters: Waiters,
    /// Every type's running-limit rules (ADR-014 step 15).
    pub(crate) running: super::credit::running::Running,
    /// Backlog limits for client requests (ADR-017).
    pub(crate) admission: super::Admission,
    /// Requests refused as busy: those that start Flows, then others.
    pub(crate) busy: [AtomicU64; 2],
    /// Whether the node is short of memory or disk (ADR-054).
    pub(crate) pressure: Arc<Pressure>,
    /// Whether the shards serve client requests (ADR-018).
    pub(crate) role: Role,
    /// The format level the shards may write (ADR-047).
    pub(crate) level: Active,
    /// Set once a replicated round was lost: the node serves nothing more
    /// until it reopens (ADR-018).
    pub(crate) poisoned: Arc<AtomicBool>,
    /// A group member's reader, set once the member started; none for a
    /// node on its own (ADR-018).
    pub(crate) reader: OnceLock<Reader>,
    /// How a member passes on what only the leader decides (ADR-064), set and
    /// missing as [`Self::reader`].
    pub(crate) passing: OnceLock<Passing>,
    /// Whether the node is on hold (ADR-049).
    pub(crate) held: bool,
    /// The workers that live, while the node leads (ADR-067).
    pub(crate) workers: Workers,
    /// Where finished Flows are kept, set once when the node has an archive
    /// (ADR-068).
    pub(crate) archive: OnceLock<Arc<super::archive::Archive>>,
    /// The files of the finished Flows that are on disk.
    pub(crate) cold: Arc<ColdStore>,
    /// Which packs of finished Flows there are.
    pub(crate) packs: Arc<Packs>,
}

/// Called once with whether the shards may answer a read.
pub(crate) type Readable = Box<dyn FnOnce(Result<(), ServiceError>) + Send>;

pub(crate) fn shard_index(partition: &Partition, shards: u16) -> Option<usize> {
    shard_for_slot(partition.slot(), shards).map(usize::from)
}

/// Precomputes the owning shard index for every auto bucket `0..=255`.
pub(crate) fn auto_shard_table(shards: u16) -> [u16; 256] {
    std::array::from_fn(|bucket| {
        let bucket = u8::try_from(bucket).unwrap_or(u8::MAX);
        shard_for_slot(Partition::Auto(bucket).slot(), shards).unwrap_or(0)
    })
}

/// Fails a request that never reached its shard.
fn refuse(request: Request) {
    request.fail(ServiceError::Unavailable);
}

impl Router {
    /// Returns the next round-robin claim turn from this thread's cache-line
    /// stripe (indexed by its 256 KiB stack region) so concurrent Tokio
    /// workers avoid cross-core atomic contention while any single thread
    /// rotates deterministically.
    pub(crate) fn next_claim_turn(&self) -> usize {
        let stack_anchor = 0_u8;
        let region = std::ptr::from_ref(&stack_anchor).addr() >> 18;
        let mixed = region.wrapping_mul(0x9E37_79B9) >> 24;
        let stripe = mixed & (TURN_STRIPES - 1);
        self.turn_stripes.get(stripe).map_or_else(
            || self.claim_turn.fetch_add(1, Ordering::Relaxed),
            |slot| slot.0.fetch_add(1, Ordering::Relaxed),
        )
    }

    /// Refuses client requests a member does not lead, and every request
    /// once a lost round stopped the node (ADR-018).
    ///
    /// # Errors
    /// [`ServiceError::Unavailable`] or [`ServiceError::Reroute`].
    pub(crate) fn serving(&self) -> Result<(), ServiceError> {
        if self.poisoned.load(Ordering::Acquire) {
            Err(ServiceError::Unavailable)
        } else if self.role.serves() {
            Ok(())
        } else {
            Err(ServiceError::Reroute)
        }
    }

    /// Calls `then` once the shards may answer a read: at once on a node
    /// outside a group; in a group, on any member, once it applied what the
    /// leader had committed when the read arrived, with the leader first
    /// confirming with a quorum that it still leads, else refused as not
    /// led here (ADR-018). A leader cut off from the others may still think
    /// it leads while they elect another and take writes, so its own reads
    /// ask as a follower's do.
    pub(crate) fn when_readable(&self, then: Readable) {
        if self.poisoned.load(Ordering::Acquire) {
            return then(Err(ServiceError::Unavailable));
        }
        match self.reader.get() {
            Some(reader) => reader.when_current(Box::new(move |current| {
                then(if current {
                    Ok(())
                } else {
                    Err(ServiceError::Reroute)
                });
            })),
            None if self.role.serves() => then(Ok(())),
            None => then(Err(ServiceError::Reroute)),
        }
    }

    pub(crate) fn send(&self, index: usize, request: Request) {
        match self.shards.get(index) {
            Some(shard) => {
                // Counted before the shard can take it, so its taking never
                // comes first.
                let weight = request.weight();
                shard.summary.backlog.fetch_add(weight, Ordering::Relaxed);
                if let Err(returned) = shard.requests.push(request, false) {
                    shard.summary.backlog.fetch_sub(weight, Ordering::Relaxed);
                    refuse(returned);
                }
            }
            None => refuse(request),
        }
    }

    /// Enqueues `request` on shard `index`, deferring `Thread::unpark` into
    /// `wakes` so a burst wakes each touched shard at most once.
    pub(crate) fn send_deferred(&self, index: usize, request: Request, wakes: &mut WakeMask) {
        match self.shards.get(index) {
            Some(shard) => {
                let weight = request.weight();
                shard.summary.backlog.fetch_add(weight, Ordering::Relaxed);
                match shard.requests.push(request, true) {
                    Ok(true) => wakes.mark(index),
                    Ok(false) => {}
                    Err(returned) => {
                        shard.summary.backlog.fetch_sub(weight, Ordering::Relaxed);
                        refuse(returned);
                    }
                }
            }
            None => refuse(request),
        }
    }

    /// Enqueues a same-shard batch under one `ShardInbox` lock and one atomic
    /// backlog update, deferring `Thread::unpark` into `wakes`.
    pub(crate) fn send_many_deferred(
        &self,
        index: usize,
        requests: &mut Vec<Request>,
        total_weight: usize,
        wakes: &mut WakeMask,
    ) {
        if requests.is_empty() {
            return;
        }
        let Some(shard) = self.shards.get(index) else {
            requests.drain(..).for_each(refuse);
            return;
        };
        shard
            .summary
            .backlog
            .fetch_add(total_weight, Ordering::Relaxed);
        match shard.requests.push_many(requests, true) {
            Ok(true) => wakes.mark(index),
            Ok(false) => {}
            Err(()) => {
                shard
                    .summary
                    .backlog
                    .fetch_sub(total_weight, Ordering::Relaxed);
                requests.drain(..).for_each(refuse);
            }
        }
    }

    /// Unparks every shard recorded in `wakes` once and clears `wakes`.
    pub(crate) fn flush_wakes(&self, wakes: &mut WakeMask) {
        let mut mask = wakes.low;
        wakes.low = 0;
        while mask != 0 {
            let bit = mask.trailing_zeros();
            mask &= mask.wrapping_sub(1);
            if let Ok(index) = usize::try_from(bit)
                && let Some(shard) = self.shards.get(index)
            {
                shard.requests.unpark();
            }
        }
        for index in wakes.high.drain(..) {
            if let Some(shard) = self.shards.get(index) {
                shard.requests.unpark();
            }
        }
    }

    pub(crate) fn route(&self, partition: &Partition) -> usize {
        match partition {
            Partition::Auto(b) => {
                usize::from(self.auto_shard.get(usize::from(*b)).copied().unwrap_or(0))
            }
            Partition::Named(_) => shard_index(partition, self.shard_count).unwrap_or(0),
        }
    }

    pub(crate) fn route_bytes(&self, name: &[u8]) -> usize {
        match Partition::auto_bucket(name) {
            Some(b) => usize::from(self.auto_shard.get(usize::from(b)).copied().unwrap_or(0)),
            None => shard_for_slot(Partition::slot_of_bytes(name), self.shard_count)
                .map_or(0, usize::from),
        }
    }
}

#[cfg(test)]
mod tests;
