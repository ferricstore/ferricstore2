//! Node-local cache of credits spent ahead for approximate limits
//! (ADR-014 step 15), with single-flight refill coalescing so concurrent cache
//! misses do not over-spend the shard lease and starve each other.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};

use super::MAX_CHUNK;
use super::claim_run::GovernedRun;

/// Per-scope, per-shard cache entries and single-flight refill waiters.
#[derive(Default)]
pub(crate) struct CacheState {
    scopes: HashMap<Vec<u8>, HashMap<u64, Slot>>,
}

/// Credits spent ahead per limit scope and shard, with their lease's expiry.
pub(crate) type Cache = Arc<Mutex<CacheState>>;

#[derive(Default)]
struct Slot {
    expires: u64,
    ids: Vec<Vec<u8>>,
    in_flight: bool,
    waiters: VecDeque<GovernedRun>,
}

/// Outcome of trying to obtain cached credits or claim the single-flight slot.
pub(super) enum Acquire {
    Hit(Box<GovernedRun>, Vec<Vec<u8>>),
    Fetch(Box<GovernedRun>, u64),
    Direct(Box<GovernedRun>),
    Queued,
}

/// Work released when an in-flight chunk spend succeeds.
pub(super) struct Fulfilled {
    pub(super) ready: Vec<(GovernedRun, Vec<Vec<u8>>)>,
    pub(super) next: Option<(Box<GovernedRun>, u64)>,
    pub(super) fallback: Vec<GovernedRun>,
}

/// Next step when an in-flight chunk spend fails.
pub(super) enum FailAction {
    Retry(u64),
    Fallback(Vec<GovernedRun>),
}

fn chunk_for_single(amount: u64) -> u64 {
    amount.saturating_mul(4).min(MAX_CHUNK).max(amount)
}

fn batch_for_waiters(leader: &GovernedRun, rest: &VecDeque<GovernedRun>) -> u64 {
    if rest.is_empty() {
        return chunk_for_single(leader.amount);
    }
    let total = rest.iter().fold(leader.amount, |sum, waiter| {
        sum.saturating_add(waiter.amount)
    });
    total.min(MAX_CHUNK).max(leader.amount)
}

/// Fast-path lookup avoiding `GovernedRun` allocation on a cache hit.
pub(super) fn take_hit(
    cache: &Cache,
    scope: &[u8],
    shard_id: u64,
    wanted: usize,
    now: u64,
) -> Option<Vec<Vec<u8>>> {
    let mut state = cache.lock().unwrap_or_else(PoisonError::into_inner);
    let slot = state.scopes.get_mut(scope)?.get_mut(&shard_id)?;
    if slot.expires <= now {
        slot.ids.clear();
        slot.expires = 0;
        return None;
    }
    if slot.ids.len() < wanted {
        return None;
    }
    let start = slot.ids.len().saturating_sub(wanted);
    Some(slot.ids.split_off(start))
}

/// Acquires cached credits, joins an in-flight chunk refill, or becomes the
/// single-flight fetcher for `(scope, shard_id)`.
pub(super) fn acquire(cache: &Cache, run: Box<GovernedRun>) -> Acquire {
    let wanted = usize::try_from(run.amount).unwrap_or(usize::MAX);
    let mut state = cache.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(slot) = state
        .scopes
        .get_mut(&run.governed.scope)
        .and_then(|shards| shards.get_mut(&run.governed.shard_id))
    {
        if slot.expires <= run.now {
            slot.ids.clear();
            slot.expires = 0;
        } else if slot.ids.len() >= wanted {
            let start = slot.ids.len().saturating_sub(wanted);
            let ids = slot.ids.split_off(start);
            return Acquire::Hit(run, ids);
        }
        if slot.in_flight {
            slot.waiters.push_back(*run);
            return Acquire::Queued;
        }
    }
    let chunk = chunk_for_single(run.amount);
    if chunk <= run.amount {
        return Acquire::Direct(run);
    }
    let slot = state
        .scopes
        .entry(run.governed.scope.clone())
        .or_default()
        .entry(run.governed.shard_id)
        .or_default();
    slot.in_flight = true;
    Acquire::Fetch(run, chunk)
}

fn stash_into(slot: &mut Slot, expires: u64, now: u64, ids: Vec<Vec<u8>>) {
    if ids.is_empty() {
        return;
    }
    if slot.expires <= now {
        slot.expires = expires;
        slot.ids = ids;
    } else {
        slot.expires = slot.expires.max(expires);
        slot.ids.extend(ids);
    }
}

/// Distributes a completed chunk spend to `leader` and queued waiters, stashes
/// any leftover credits, and starts the next coalesced refill if waiters remain.
pub(super) fn complete_fetch(
    cache: &Cache,
    leader: Box<GovernedRun>,
    mut ids: Vec<Vec<u8>>,
    expires: u64,
) -> Fulfilled {
    let wanted = usize::try_from(leader.amount).unwrap_or(usize::MAX);
    let now = leader.now;
    let mut state = cache.lock().unwrap_or_else(PoisonError::into_inner);
    let slot = state
        .scopes
        .entry(leader.governed.scope.clone())
        .or_default()
        .entry(leader.governed.shard_id)
        .or_default();
    if ids.len() < wanted {
        stash_into(slot, expires, now, ids);
        slot.in_flight = false;
        let mut fallback = vec![*leader];
        fallback.extend(slot.waiters.drain(..));
        return Fulfilled {
            ready: Vec::new(),
            next: None,
            fallback,
        };
    }
    let rest = ids.split_off(wanted);
    let mut ready = vec![(*leader, ids)];
    stash_into(slot, expires, now, rest);
    let mut remaining = VecDeque::new();
    while let Some(waiter) = slot.waiters.pop_front() {
        let need = usize::try_from(waiter.amount).unwrap_or(usize::MAX);
        if slot.expires > waiter.now && slot.ids.len() >= need {
            let start = slot.ids.len().saturating_sub(need);
            ready.push((waiter, slot.ids.split_off(start)));
        } else {
            remaining.push_back(waiter);
        }
    }
    let Some(next_leader) = remaining.pop_front() else {
        slot.in_flight = false;
        return Fulfilled {
            ready,
            next: None,
            fallback: Vec::new(),
        };
    };
    let batch = batch_for_waiters(&next_leader, &remaining);
    if batch > next_leader.amount {
        slot.waiters = remaining;
        slot.in_flight = true;
        return Fulfilled {
            ready,
            next: Some((Box::new(next_leader), batch)),
            fallback: Vec::new(),
        };
    }
    slot.in_flight = false;
    let mut fallback = vec![next_leader];
    fallback.extend(remaining);
    Fulfilled {
        ready,
        next: None,
        fallback,
    }
}

/// Handles a failed chunk spend: bisects the batch while waiters are queued and
/// the refusal indicates partial capacity, otherwise releases waiters to strict spend.
pub(super) fn fail_fetch(
    cache: &Cache,
    scope: &[u8],
    shard_id: u64,
    (attempt, min_amount): (u64, u64),
    allow_bisect: bool,
) -> FailAction {
    let mut state = cache.lock().unwrap_or_else(PoisonError::into_inner);
    let Some(slot) = state
        .scopes
        .get_mut(scope)
        .and_then(|shards| shards.get_mut(&shard_id))
    else {
        return FailAction::Fallback(Vec::new());
    };
    if allow_bisect && !slot.waiters.is_empty() {
        let half = attempt.checked_div(2).unwrap_or(0);
        if half > min_amount {
            return FailAction::Retry(half);
        }
    }
    slot.in_flight = false;
    FailAction::Fallback(slot.waiters.drain(..).collect())
}

/// Clears `in_flight` and drains queued waiters when the router has stopped.
pub(super) fn abort_fetch(cache: &Cache, scope: &[u8], shard_id: u64) -> Vec<GovernedRun> {
    let mut state = cache.lock().unwrap_or_else(PoisonError::into_inner);
    let Some(slot) = state
        .scopes
        .get_mut(scope)
        .and_then(|shards| shards.get_mut(&shard_id))
    else {
        return Vec::new();
    };
    slot.in_flight = false;
    slot.waiters.drain(..).collect()
}
