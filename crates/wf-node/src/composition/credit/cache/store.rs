//! 64-way cache-line-aligned backing store for [`super::Cache`].
//!
//! Maps `(scope, shard_id)` via `(fnv_mix(scope) + shard_id) & 63` so up to 64
//! lease shards of a single hot `flow_type` land on guaranteed-distinct mutex
//! stripes with zero cross-shard lock contention or false sharing.

use std::collections::VecDeque;
use std::sync::{Mutex, PoisonError};

use foldhash::HashMap;

use super::super::claim_run::GovernedRun;

const CACHE_STRIPES: usize = 64;
const CACHE_STRIPE_MASK: usize = 63;

#[derive(Default)]
pub(super) struct Slot {
    pub(super) expires: u64,
    pub(super) ids: Vec<Vec<u8>>,
    pub(super) in_flight: bool,
    pub(super) waiters: VecDeque<GovernedRun>,
}

/// The lease generation that the reservation `id` names.
fn generation(id: &[u8]) -> Option<&[u8]> {
    id.split(|&byte| byte == b':').nth(1)
}

impl Slot {
    /// Whether the lease of the credits kept here ended before that of `ids`
    /// began, though not yet by the clock of the claim that fetched them: a new
    /// lease has a new generation, which its reservations name
    /// (`flr1:<generation>:<batch>:<n>`).
    pub(super) fn ended_before(&self, ids: &[Vec<u8>]) -> bool {
        match (self.ids.last(), ids.first()) {
            (Some(kept), Some(new)) => generation(kept) != generation(new),
            _ => false,
        }
    }
}

#[derive(Default)]
pub(super) struct ShardSlots {
    scopes: HashMap<Vec<u8>, HashMap<u64, Slot>>,
}

impl ShardSlots {
    pub(super) fn get(&self, scope: &[u8], shard_id: u64) -> Option<&Slot> {
        self.scopes.get(scope)?.get(&shard_id)
    }

    pub(super) fn get_mut(&mut self, scope: &[u8], shard_id: u64) -> Option<&mut Slot> {
        self.scopes.get_mut(scope)?.get_mut(&shard_id)
    }

    pub(super) fn get_or_insert(&mut self, scope: &[u8], shard_id: u64) -> &mut Slot {
        self.scopes
            .entry(scope.to_vec())
            .or_default()
            .entry(shard_id)
            .or_default()
    }
}

#[repr(align(64))]
struct CacheStripe {
    state: Mutex<ShardSlots>,
}

impl Default for CacheStripe {
    fn default() -> Self {
        Self {
            state: Mutex::new(ShardSlots::default()),
        }
    }
}

/// 64-way sharded node-local credit cache.
pub(crate) struct ShardedCache {
    stripes: [CacheStripe; CACHE_STRIPES],
}

impl Default for ShardedCache {
    fn default() -> Self {
        Self {
            stripes: std::array::from_fn(|_| CacheStripe::default()),
        }
    }
}

fn fnv_mix_bytes(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash ^= hash.wrapping_shr(30);
    hash = hash.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash ^= hash.wrapping_shr(27);
    hash = hash.wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^ hash.wrapping_shr(31)
}

/// Collision-free stripe index for up to 64 lease shards of the same scope.
pub(in super::super) fn stripe_index(scope: &[u8], shard_id: u64) -> usize {
    let base = usize::try_from(fnv_mix_bytes(scope) & 63).unwrap_or(0);
    let offset = usize::try_from(shard_id & 63).unwrap_or(0);
    base.wrapping_add(offset) & CACHE_STRIPE_MASK
}

impl ShardedCache {
    /// Forgets every credit spent ahead, on a member that takes over: it kept
    /// them when it last led, and the limits it now holds count them as lost.
    pub(crate) fn forget(&self) {
        for stripe in &self.stripes {
            let mut slots = stripe.state.lock().unwrap_or_else(PoisonError::into_inner);
            for slot in slots.scopes.values_mut().flat_map(HashMap::values_mut) {
                slot.ids.clear();
                slot.expires = 0;
            }
        }
    }

    pub(super) fn with_stripe<R>(
        &self,
        scope: &[u8],
        shard_id: u64,
        f: impl FnOnce(&mut ShardSlots) -> R,
    ) -> R {
        let idx = stripe_index(scope, shard_id);
        let Some(stripe) = self.stripes.get(idx).or_else(|| self.stripes.first()) else {
            return f(&mut ShardSlots::default());
        };
        let mut guard = stripe.state.lock().unwrap_or_else(PoisonError::into_inner);
        f(&mut guard)
    }
}

/// How many credits `cache` keeps ahead for a claim whose lease ends at
/// `until`.
pub(in super::super) fn kept(cache: &ShardedCache, lease: (&[u8], u64), until: u64) -> u64 {
    cache.with_stripe(lease.0, lease.1, |slots| {
        let slot = slots.get(lease.0, lease.1);
        let lasting = slot.filter(|slot| slot.expires >= until);
        lasting.map_or(0, |slot| u64::try_from(slot.ids.len()).unwrap_or(u64::MAX))
    })
}
