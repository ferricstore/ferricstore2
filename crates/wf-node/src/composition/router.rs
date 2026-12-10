//! Routes requests to shard threads and splits claims over them.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use wf_application::commands::queue::{ClaimFlows, Partition, ServiceError, shard_for_slot};
use wf_consensus::group::Reader;

use crate::supervision::shard::role::Role;
use crate::supervision::shard::{Request, ShardSender, ShardSummary};
use crate::supervision::waiters::Waiters;

/// The node's connection to one shard thread.
pub(crate) struct ShardLink {
    pub(crate) requests: ShardSender,
    pub(crate) summary: Arc<ShardSummary>,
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

/// Every shard, and the waiter thread. Dropping the last reference closes the
/// shards' request inboxes.
pub(crate) struct Router {
    pub(crate) shards: Vec<ShardLink>,
    pub(crate) shard_count: u16,
    /// Precomputed auto-bucket (`0..=255`) -> shard index table for O(1) routing.
    pub(crate) auto_shard: [u16; 256],
    pub(crate) waiters: Waiters,
    /// Every type's running-limit rules (ADR-014 step 15).
    pub(crate) running: super::credit::running::Running,
    /// Backlog limits for client requests (ADR-017).
    pub(crate) admission: super::Admission,
    /// Whether the shards serve client requests (ADR-018).
    pub(crate) role: Role,
    /// Set once a replicated round was lost: the node serves nothing more
    /// until it reopens (ADR-018).
    pub(crate) poisoned: Arc<AtomicBool>,
    /// Turns claims take to start sharing their limit at another shard
    /// (audit gap G25).
    pub(crate) claim_turn: AtomicUsize,
    /// A group member's reader, set once the member started; none for a
    /// node on its own (ADR-018).
    pub(crate) reader: OnceLock<Reader>,
    /// The users and the password thread (ADR-030).
    pub(crate) access: super::access::Access,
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
            Partition::Auto(bucket) => usize::from(
                self.auto_shard
                    .get(usize::from(*bucket))
                    .copied()
                    .unwrap_or(0),
            ),
            Partition::Named(_) => shard_index(partition, self.shard_count).unwrap_or(0),
        }
    }

    /// Shards that may hold Flows the claim can take: the owners of its
    /// partitions, or every shard with a nonzero weight.
    pub(crate) fn holders(
        &self,
        request: &ClaimFlows,
        partitions: Option<&[Partition]>,
    ) -> Vec<(usize, u64)> {
        match partitions {
            Some(partitions) => {
                let mut owners: Vec<usize> = partitions
                    .iter()
                    .map(|partition| self.route(partition))
                    .collect();
                owners.sort_unstable();
                owners.dedup();
                owners.into_iter().map(|owner| (owner, 1)).collect()
            }
            None => self.weights(request),
        }
    }

    /// The first round's shards among `holders`: those with due-indexed
    /// Flows, weighted by them, so ready work comes before expired leases
    /// (Elixir's limit-one preference); `holders` itself for a claim of
    /// expired leases only, one naming partitions, or when no shard has
    /// due-indexed Flows.
    pub(crate) fn due_first(
        &self,
        request: &ClaimFlows,
        partitions: bool,
        holders: Vec<(usize, u64)>,
    ) -> Vec<(usize, u64)> {
        if partitions || request.running_only() || request.reclaim.is_none() {
            return holders;
        }
        let ready: Vec<(usize, u64)> = holders
            .iter()
            .filter_map(|(index, _)| {
                let count = self
                    .shards
                    .get(*index)?
                    .summary
                    .ready
                    .load(Ordering::Relaxed);
                (count > 0).then_some((*index, count))
            })
            .collect();
        if ready.is_empty() { holders } else { ready }
    }

    /// Whether a lease on some shard has expired by `now`, as of the
    /// shards' last rounds.
    pub(crate) fn any_expired(&self, now: u64) -> bool {
        self.shards
            .iter()
            .any(|shard| shard.summary.expiry.load(Ordering::Relaxed) <= now)
    }

    /// Whether due-indexed Flows of more than one priority are held, as of
    /// the shards' last rounds (of any type). A claim without a priority
    /// filter then peeks first, so it takes the highest priority its own
    /// Flows have (audit gaps G25, G30).
    pub(crate) fn mixed_priorities(&self) -> bool {
        let mut mask = 0_u8;
        for shard in &self.shards {
            mask |= shard.summary.priority_mask.load(Ordering::Relaxed);
            if mask.count_ones() > 1 {
                return true;
            }
        }
        false
    }

    /// Per shard, the indexed Flows the claim may take: due-indexed Flows,
    /// plus leased ones when it reclaims. Shards with none are left out.
    fn weights(&self, request: &ClaimFlows) -> Vec<(usize, u64)> {
        let running = request.running_only();
        let reclaim = request.reclaim.is_some();
        let mut out = Vec::with_capacity(self.shards.len());
        for (index, shard) in self.shards.iter().enumerate() {
            let ready = if running {
                0
            } else {
                shard.summary.ready.load(Ordering::Relaxed)
            };
            let leased = if running || reclaim {
                shard.summary.leased.load(Ordering::Relaxed)
            } else {
                0
            };
            let weight = ready.saturating_add(leased);
            if weight > 0 {
                out.push((index, weight));
            }
        }
        out
    }
}

/// Splits `limit` over weighted shards: one each first (when the limit
/// reaches that far, from the shard `turn` names on, so small claims take
/// turns), then the rest by weight, proportional floors and then one at a
/// time from `turn` on. Shards with a zero share are left out.
pub(crate) fn split(limit: usize, weights: &[(usize, u64)], turn: usize) -> Vec<(usize, usize)> {
    let count = weights.len();
    if count == 0 || limit == 0 {
        return Vec::new();
    }
    let start = turn.checked_rem(count).unwrap_or(0);
    let ordered = weights.iter().skip(start).chain(weights.iter().take(start));
    if limit <= count {
        return ordered.take(limit).map(|(index, _)| (*index, 1)).collect();
    }
    let rest = u128::try_from(limit.saturating_sub(count)).unwrap_or(0);
    let total: u128 = weights.iter().map(|(_, weight)| u128::from(*weight)).sum();
    let mut shares: Vec<(usize, usize)> = Vec::with_capacity(count);
    let mut assigned = 0_u128;
    for &(index, weight) in ordered {
        let extra = rest
            .checked_mul(u128::from(weight))
            .and_then(|scaled| scaled.checked_div(total))
            .unwrap_or(0);
        assigned = assigned.saturating_add(extra);
        let share = usize::try_from(extra.saturating_add(1)).unwrap_or(usize::MAX);
        shares.push((index, share));
    }
    let mut left = usize::try_from(rest.saturating_sub(assigned)).unwrap_or(0);
    for (_, share) in &mut shares {
        if left == 0 {
            break;
        }
        *share = share.saturating_add(1);
        left = left.saturating_sub(1);
    }
    shares
}
