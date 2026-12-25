//! Node-local 64-way sharded cache of credits spent ahead for approximate
//! limits (ADR-014 step 15), with single-flight refill coalescing so
//! concurrent cache misses do not over-spend the shard lease and starve each
//! other.

mod store;

use std::collections::VecDeque;
use std::sync::Arc;

use wf_application::commands::queue::ServiceError;

use super::claim_run::GovernedRun;
use super::{Governed, MAX_CHUNK, SpendReply};
pub(super) use store::kept;
#[cfg(test)]
pub(super) use store::stripe_index;
use store::{ShardedCache, Slot};

/// Credits spent ahead per limit scope and shard, with their lease's expiry.
pub(crate) type Cache = Arc<ShardedCache>;

/// Drop guard for an active single-flight chunk refill (`in_flight == true`).
///
/// Disarm at the start of the spend callback via [`Self::disarm`]. If dropped
/// while still armed (for example when a shard drops the callback without
/// invoking it), clears `in_flight` and answers the leader plus every queued
/// waiter with [`ServiceError::Unavailable`] so `(scope, shard_id)` can never
/// wedge forever.
pub(super) struct FetchGuard {
    cache: Cache,
    run: Option<Box<GovernedRun>>,
}

impl FetchGuard {
    pub(super) fn new(cache: Cache, run: Box<GovernedRun>) -> Self {
        Self {
            cache,
            run: Some(run),
        }
    }

    pub(super) fn cache(&self) -> &Cache {
        &self.cache
    }

    pub(super) fn run(&self) -> Option<&GovernedRun> {
        self.run.as_deref()
    }

    pub(super) fn run_mut(&mut self) -> Option<&mut GovernedRun> {
        self.run.as_deref_mut()
    }

    pub(super) fn disarm(mut self) -> Option<(Cache, Box<GovernedRun>)> {
        let run = self.run.take()?;
        Some((Arc::clone(&self.cache), run))
    }
}

impl Drop for FetchGuard {
    fn drop(&mut self) {
        let Some(run) = self.run.take() else {
            return;
        };
        let waiters = abort_fetch(&self.cache, &run.governed.scope, run.governed.shard_id);
        run.fail(ServiceError::Unavailable);
        for waiter in waiters {
            waiter.fail(ServiceError::Unavailable);
        }
    }
}

/// Outcome of trying to obtain cached credits or claim the single-flight slot.
pub(super) enum Acquire {
    Hit(Box<GovernedRun>, Vec<Vec<u8>>),
    Fetch(FetchGuard, u64),
    Direct(Box<GovernedRun>),
    Queued,
}

/// Follow-up single-flight action when queued waiters remain after a fetch.
pub(super) enum FulfilledNext {
    None,
    Spend(FetchGuard, u64),
    Lease(FetchGuard),
}

/// Work released when an in-flight chunk spend succeeds.
pub(super) struct Fulfilled {
    pub(super) ready: Vec<(GovernedRun, Vec<Vec<u8>>)>,
    pub(super) cached_remaining: usize,
    pub(super) next: FulfilledNext,
    pub(super) fallback: Vec<GovernedRun>,
    /// Credits whose time ran out during the fetch, for the caller to release.
    pub(super) lapsed: Vec<Vec<u8>>,
}

/// Next step when an in-flight chunk spend fails.
pub(super) enum FailAction {
    Retry(FetchGuard, u64),
    Fallback(Box<GovernedRun>, Vec<GovernedRun>),
}

/// The most a fetch asks for ahead of need: a policy's whole running limit,
/// since the credits it leaves in the cache serve any worker of the type.
fn most_ahead(governed: &Governed) -> u64 {
    governed
        .auto
        .as_ref()
        .map_or(MAX_CHUNK, |auto| auto.limit.clamp(1, MAX_CHUNK))
}

fn chunk_for_single(governed: &Governed, amount: u64) -> u64 {
    let cap = most_ahead(governed);
    amount.saturating_mul(4).min(cap).max(amount)
}

fn waiters_demand(leader_amount: u64, rest: &VecDeque<GovernedRun>) -> u64 {
    rest.iter().fold(leader_amount, |sum, waiter| {
        sum.saturating_add(waiter.amount)
    })
}

fn desired_for_waiters(leader: &GovernedRun, rest: &VecDeque<GovernedRun>) -> u64 {
    if rest.is_empty() {
        return chunk_for_single(&leader.governed, leader.amount);
    }
    waiters_demand(leader.amount, rest)
        .min(MAX_CHUNK)
        .max(leader.amount)
}

/// Computes the `Op::Lease` size for the active single-flight fetch, bounded
/// by the limit unless the policy configures a larger explicit `lease_size` or
/// the leader itself asks for more.
pub(super) fn lease_amount_for_fetch(cache: &Cache, leader: &GovernedRun) -> u64 {
    let total = cache.with_stripe(&leader.governed.scope, leader.governed.shard_id, |slots| {
        slots
            .get(&leader.governed.scope, leader.governed.shard_id)
            .map_or(leader.amount, |slot| {
                desired_for_waiters(leader, &slot.waiters)
            })
    });
    let most = most_ahead(&leader.governed);
    let min_lease = leader
        .governed
        .auto
        .as_ref()
        .map_or(leader.amount, |auto| leader.amount.max(auto.lease_size));
    total.min(most).max(min_lease).clamp(1, MAX_CHUNK)
}

/// Computes the exact `Op::Spend` batch right after a single-flight `Op::Lease`
/// succeeds, capped by the lease's reported `available` credits so it never
/// overshoots into unnecessary bisection.
pub(super) fn spend_batch_after_lease(
    cache: &Cache,
    leader: &GovernedRun,
    lease_available: u64,
) -> u64 {
    let desired = cache.with_stripe(&leader.governed.scope, leader.governed.shard_id, |slots| {
        slots
            .get(&leader.governed.scope, leader.governed.shard_id)
            .map_or_else(
                || chunk_for_single(&leader.governed, leader.amount),
                |slot| desired_for_waiters(leader, &slot.waiters),
            )
    });
    if lease_available >= leader.amount {
        desired.min(lease_available).max(leader.amount)
    } else {
        leader.amount
    }
}

/// What the cache has for a claim.
pub(super) enum Cached {
    Hit(Vec<Vec<u8>>),
    /// Too few, or for too short a time; with the credits of the latter: the
    /// lease they were spent from may live on, so the caller releases them.
    Miss(Vec<Vec<u8>>),
}

/// Fast-path lookup avoiding `GovernedRun` allocation on a cache hit, for a
/// claim whose own lease ends at `until`. The limit is not told of a hit, so
/// the lease the credits were spent from must last as long as the claim's:
/// once it ends, its places are free, whoever still runs on them.
pub(super) fn take_hit(
    cache: &Cache,
    scope: &[u8],
    shard_id: u64,
    wanted: usize,
    until: u64,
) -> Cached {
    cache.with_stripe(scope, shard_id, |slots| {
        let Some(slot) = slots.get_mut(scope, shard_id) else {
            return Cached::Miss(Vec::new());
        };
        if slot.expires < until {
            slot.expires = 0;
            return Cached::Miss(std::mem::take(&mut slot.ids));
        }
        if slot.ids.len() < wanted {
            return Cached::Miss(Vec::new());
        }
        let start = slot.ids.len().saturating_sub(wanted);
        Cached::Hit(slot.ids.split_off(start))
    })
}

/// Acquires cached credits, joins an in-flight chunk refill, or becomes the
/// single-flight fetcher for `(scope, shard_id)`.
pub(super) fn acquire(cache: &Cache, run: Box<GovernedRun>) -> Acquire {
    let wanted = usize::try_from(run.amount).unwrap_or(usize::MAX);
    let scope = run.governed.scope.clone();
    let shard_id = run.governed.shard_id;
    cache.with_stripe(&scope, shard_id, |slots| {
        if let Some(slot) = slots.get_mut(&scope, shard_id) {
            if slot.expires >= run.until() && slot.ids.len() >= wanted {
                let start = slot.ids.len().saturating_sub(wanted);
                let ids = slot.ids.split_off(start);
                return Acquire::Hit(run, ids);
            }
            if slot.in_flight {
                slot.waiters.push_back(*run);
                return Acquire::Queued;
            }
        }
        let chunk = chunk_for_single(&run.governed, run.amount);
        // Keep policy auto-leased limits inside single-flight even when `chunk ==
        // amount` so cold-start `Op::Lease` requests coalesce per shard.
        if chunk <= run.amount && run.governed.auto.is_none() {
            return Acquire::Direct(run);
        }
        let slot = slots.get_or_insert(&scope, shard_id);
        slot.in_flight = true;
        Acquire::Fetch(FetchGuard::new(Arc::clone(cache), run), chunk)
    })
}

/// Keeps `ids`, returning those kept until now if the lease they were spent
/// from may have ended meanwhile: it may live on, too.
fn stash_into(slot: &mut Slot, expires: u64, now: u64, ids: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    if slot.expires <= now {
        slot.expires = expires;
        return std::mem::replace(&mut slot.ids, ids);
    }
    slot.expires = slot.expires.max(expires);
    slot.ids.extend(ids);
    Vec::new()
}

/// Distributes a completed chunk spend to `leader` and queued waiters, stashes
/// any leftover credits, and starts the next coalesced refill or lease only
/// when the limit owner still reports usable capacity.
pub(super) fn complete_fetch(
    cache: &Cache,
    leader: Box<GovernedRun>,
    reply: SpendReply,
) -> Fulfilled {
    let SpendReply {
        mut ids,
        expires,
        lease_available,
        owner_free,
    } = reply;
    let wanted = usize::try_from(leader.amount).unwrap_or(usize::MAX);
    let now = leader.now;
    let scope = leader.governed.scope.clone();
    let shard_id = leader.governed.shard_id;
    cache.with_stripe(&scope, shard_id, |slots| {
        let slot = slots.get_or_insert(&scope, shard_id);
        if slot.ended_before(&ids) {
            slot.expires = 0;
        }
        if ids.len() < wanted {
            let lapsed = stash_into(slot, expires, now, ids);
            slot.in_flight = false;
            let mut fallback = vec![*leader];
            fallback.extend(slot.waiters.drain(..));
            let cached_remaining = slot.ids.len();
            return Fulfilled {
                ready: Vec::new(),
                cached_remaining,
                next: FulfilledNext::None,
                fallback,
                lapsed,
            };
        }
        let rest = ids.split_off(wanted);
        let mut ready = vec![(*leader, ids)];
        let lapsed = stash_into(slot, expires, now, rest);
        let mut remaining = VecDeque::new();
        while let Some(waiter) = slot.waiters.pop_front() {
            let need = usize::try_from(waiter.amount).unwrap_or(usize::MAX);
            if slot.expires >= waiter.until() && slot.ids.len() >= need {
                let start = slot.ids.len().saturating_sub(need);
                ready.push((waiter, slot.ids.split_off(start)));
            } else {
                remaining.push_back(waiter);
            }
        }
        let cached_remaining = slot.ids.len();
        let Some(next_leader) = remaining.pop_front() else {
            slot.in_flight = false;
            return Fulfilled {
                ready,
                cached_remaining,
                next: FulfilledNext::None,
                fallback: Vec::new(),
                lapsed,
            };
        };
        if lease_available >= next_leader.amount {
            let desired = desired_for_waiters(&next_leader, &remaining);
            let batch = desired.min(lease_available).max(next_leader.amount);
            slot.waiters = remaining;
            slot.in_flight = true;
            return Fulfilled {
                ready,
                cached_remaining,
                next: FulfilledNext::Spend(
                    FetchGuard::new(Arc::clone(cache), Box::new(next_leader)),
                    batch,
                ),
                fallback: Vec::new(),
                lapsed,
            };
        }
        if owner_free > 0 && next_leader.governed.auto.is_some() {
            slot.waiters = remaining;
            slot.in_flight = true;
            return Fulfilled {
                ready,
                cached_remaining,
                next: FulfilledNext::Lease(FetchGuard::new(
                    Arc::clone(cache),
                    Box::new(next_leader),
                )),
                fallback: Vec::new(),
                lapsed,
            };
        }
        slot.in_flight = false;
        let mut fallback = vec![next_leader];
        fallback.extend(remaining);
        Fulfilled {
            ready,
            cached_remaining,
            next: FulfilledNext::None,
            fallback,
            lapsed,
        }
    })
}

/// Handles a failed chunk spend: bisects the batch while waiters are queued and
/// the refusal indicates partial capacity, otherwise releases waiters to strict spend.
pub(super) fn fail_fetch(
    cache: &Cache,
    run: Box<GovernedRun>,
    attempt: u64,
    allow_bisect: bool,
) -> FailAction {
    let scope = run.governed.scope.clone();
    let shard_id = run.governed.shard_id;
    cache.with_stripe(&scope, shard_id, |slots| {
        let Some(slot) = slots.get_mut(&scope, shard_id) else {
            return FailAction::Fallback(run, Vec::new());
        };
        if allow_bisect && !slot.waiters.is_empty() {
            let half = attempt.checked_div(2).unwrap_or(0);
            if half > run.amount {
                return FailAction::Retry(FetchGuard::new(Arc::clone(cache), run), half);
            }
        }
        slot.in_flight = false;
        let waiters = slot.waiters.drain(..).collect();
        FailAction::Fallback(run, waiters)
    })
}

/// Clears `in_flight` and drains queued waiters when the router has stopped.
pub(super) fn abort_fetch(cache: &Cache, scope: &[u8], shard_id: u64) -> Vec<GovernedRun> {
    cache.with_stripe(scope, shard_id, |slots| {
        let Some(slot) = slots.get_mut(scope, shard_id) else {
            return Vec::new();
        };
        slot.in_flight = false;
        slot.waiters.drain(..).collect()
    })
}
