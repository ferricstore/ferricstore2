//! Limits, as `Governance.CreditLease` and `LimitStore` keep them: a
//! scope's credits, leased out per node shard. A lease takes up to the
//! credits asked for from what is free (marking credits on other leases for
//! reclaim when there are none); a spend moves a lease's available credits
//! into use under generated reservation ids; a release by those ids returns
//! them to the lease. Expired leases are reclaimed; a lease whose spent
//! credits are all released starts a new generation, as Elixir retires a
//! released reservation epoch.

use std::collections::{BTreeMap, BTreeSet};

use super::super::FlowError;
use super::super::MAX_EXACT;
use super::super::effect::denial::{Denial, Field};
use super::super::term::{Term, map};

mod decide;
mod request;
mod stored;
#[cfg(test)]
mod tests;

pub use decide::{
    SpendFast, decide_in_memory, decide_lease_fast, decide_spend_fast, decide_spend_owner,
    release_many_in_memory, release_many_owner, release_many_slices,
};
pub use request::{Command, Configuration, Fields, List, Op, parse, parse_list};
pub use stored::fingerprint;

/// Reservation ids after which a lease starts a new generation, idle or not.
const MAX_RECORDED: u64 = 256 * 256;

/// One shard's lease of a scope's credits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lease {
    /// The shard.
    pub shard_id: u64,
    /// Its generation.
    pub epoch: u64,
    /// When it lapses.
    pub expires_at_ms: u64,
    /// Credits it may spend.
    pub available: u64,
    /// Credits spent and not released.
    pub in_use: u64,
    /// Credits another shard asked for back.
    pub pending_reclaim: u64,
    /// The last spend.
    pub last_spend_at_ms: Option<u64>,
    /// Reservation ids in use in this generation.
    pub active: BTreeSet<Vec<u8>>,
    /// Reservation ids recorded in this generation.
    pub recorded: u64,
}

/// A scope's credits and their leases.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Owner {
    /// The scope.
    pub scope: Vec<u8>,
    /// Credits in all.
    pub limit: u64,
    /// Credits not leased.
    pub free: u64,
    /// The configuration's version.
    pub config_version: u64,
    /// The newest lease generation.
    pub epoch: u64,
    /// The policy version's fingerprint: SHA-256 of its Erlang term.
    pub policy_version: Option<[u8; 32]>,
    /// Leases by shard.
    pub leases: BTreeMap<u64, Lease>,
    /// Spend batches so far, numbering generated reservation ids.
    pub batches: u64,
}

fn rejected(text: &str) -> FlowError {
    FlowError::rejected(text.to_owned())
}

impl Lease {
    fn new(shard_id: u64, epoch: u64) -> Self {
        Self {
            shard_id,
            epoch,
            expires_at_ms: 0,
            available: 0,
            in_use: 0,
            pending_reclaim: 0,
            last_spend_at_ms: None,
            active: BTreeSet::new(),
            recorded: 0,
        }
    }
}

impl Owner {
    /// `CreditLease.owner/3`.
    #[must_use]
    pub fn new(
        scope: &[u8],
        limit: u64,
        config_version: u64,
        policy_version: Option<[u8; 32]>,
    ) -> Self {
        Self {
            scope: scope.to_vec(),
            limit,
            free: limit,
            config_version,
            epoch: 0,
            policy_version,
            leases: BTreeMap::new(),
            batches: 0,
        }
    }

    fn exhausted(&self, shard: u64, requested: u64) -> FlowError {
        let mut message = b"Governance credits exhausted for ".to_vec();
        message.extend_from_slice(&self.scope);
        let mut denial = Denial::new(
            "GOVERNANCE_LIMIT_EXCEEDED",
            message,
            vec![
                ("policy", Some(b"limit".to_vec())),
                ("scope", Some(self.scope.clone())),
            ],
        )
        .with("requested", Field::Int(requested))
        .with("free", Field::Int(self.free))
        .with("limit", Field::Int(self.limit));
        denial.leased = self.leases.get(&shard).map_or(0, |lease| lease.available);
        FlowError::Governance(Box::new(denial))
    }

    /// `rebalance_capacity/1`: drains available credits, lowest shard first,
    /// when more are leased than the limit allows. Returns `true` if any field
    /// changed.
    fn rebalance(&mut self) -> bool {
        let allocated = |leases: &BTreeMap<u64, Lease>| {
            leases.values().fold(0_u64, |sum, lease| {
                sum.saturating_add(lease.available)
                    .saturating_add(lease.in_use)
            })
        };
        let mut excess = allocated(&self.leases).saturating_sub(self.limit);
        let mut changed = false;
        for lease in self.leases.values_mut() {
            let drained = lease.available.min(excess);
            let next_available = lease.available.saturating_sub(drained);
            let next_reclaim = lease.pending_reclaim.min(next_available);
            if next_available != lease.available || next_reclaim != lease.pending_reclaim {
                lease.available = next_available;
                lease.pending_reclaim = next_reclaim;
                changed = true;
            }
            excess = excess.saturating_sub(drained);
        }
        let next_free = self.limit.saturating_sub(allocated(&self.leases));
        if next_free != self.free {
            self.free = next_free;
            changed = true;
        }
        changed
    }

    /// `reclaim_expired/2`. Returns `true` if any lease or capacity changed.
    pub(crate) fn reclaim(&mut self, now: u64) -> bool {
        let before = self.leases.len();
        self.leases.retain(|_, lease| lease.expires_at_ms > now);
        let removed = self.leases.len() != before;
        let rebalanced = self.rebalance();
        removed || rebalanced
    }

    /// `CreditLease.reconfigure/4`. Returns `Ok(true)` if the owner changed.
    fn reconfigure(
        &mut self,
        limit: u64,
        version: u64,
        policy: Option<[u8; 32]>,
    ) -> Result<bool, FlowError> {
        if version < self.config_version {
            return Ok(false);
        }
        let conflict = policy.is_some() && self.policy_version != policy;
        if version == self.config_version {
            return if limit != self.limit || conflict {
                Err(rejected("ERR flow limit config_version conflict"))
            } else {
                Ok(false)
            };
        }
        self.limit = limit;
        self.config_version = version;
        self.policy_version = policy;
        let _ = self.rebalance();
        Ok(true)
    }

    /// `CreditLease.grant/4`, after reclaiming expired leases. A refusal
    /// marks credits on the other leases for reclaim. Returns `(result, changed)`.
    fn grant_core(
        &mut self,
        shard: u64,
        requested: u64,
        (now, ttl): (u64, u64),
    ) -> (Result<(u64, u64), FlowError>, bool) {
        let mut changed = self.reclaim(now);
        let grant = requested.min(self.free);
        if grant == 0 {
            changed |= self.mark_reclaim(shard, requested);
            return (Err(self.exhausted(shard, requested)), changed);
        }
        if !self.leases.contains_key(&shard) && self.epoch >= MAX_EXACT {
            return (
                Err(rejected("ERR flow limit lease generation exhausted")),
                changed,
            );
        }
        let next = self.epoch.saturating_add(1);
        let lease = self
            .leases
            .entry(shard)
            .or_insert_with(|| Lease::new(shard, next));
        lease.available = lease.available.saturating_add(grant);
        lease.expires_at_ms = lease.expires_at_ms.max(now.saturating_add(ttl));
        lease.pending_reclaim = lease.pending_reclaim.saturating_sub(grant);
        let lease_available = lease.available;
        let lease_epoch = lease.epoch;
        self.free = self.free.saturating_sub(grant);
        self.epoch = self.epoch.max(lease_epoch);
        (Ok((lease_available, self.free)), true)
    }

    fn grant_view(
        &mut self,
        shard: u64,
        requested: u64,
        (now, ttl): (u64, u64),
    ) -> (Result<Term, FlowError>, bool) {
        let (res, changed) = self.grant_core(shard, requested, (now, ttl));
        let reply = res.map(|_| {
            let lease_view = self.leases.get(&shard).map_or(Term::Nil, Lease::view);
            map(vec![("owner", self.view()), ("lease", lease_view)])
        });
        (reply, changed)
    }

    fn mark_reclaim(&mut self, asking: u64, requested: u64) -> bool {
        let mut remaining = requested;
        let mut changed = false;
        for (shard, lease) in &mut self.leases {
            if remaining == 0 {
                break;
            }
            if *shard == asking {
                continue;
            }
            let reclaim = lease
                .available
                .saturating_sub(lease.pending_reclaim)
                .min(remaining);
            if reclaim > 0 {
                lease.pending_reclaim = lease.pending_reclaim.saturating_add(reclaim);
                remaining = remaining.saturating_sub(reclaim);
                changed = true;
            }
        }
        changed
    }

    /// `flow_limit_retire_released_epoch/3`: a lease with recorded
    /// reservations, none in use, starts a new generation.
    fn retire(&mut self, shard: u64) -> Result<bool, FlowError> {
        let Some(lease) = self.leases.get(&shard) else {
            return Ok(false);
        };
        if lease.in_use != 0 || lease.recorded == 0 {
            return Ok(false);
        }
        self.start_generation(shard)?;
        if let Some(lease) = self.leases.get_mut(&shard) {
            lease.active.clear();
        }
        Ok(true)
    }

    /// Gives the shard's lease the next generation, which has recorded only
    /// the reservations still in use.
    fn start_generation(&mut self, shard: u64) -> Result<u64, FlowError> {
        if self.epoch >= MAX_EXACT {
            return Err(rejected("ERR flow limit lease generation is exhausted"));
        }
        self.epoch = self.epoch.saturating_add(1);
        if let Some(lease) = self.leases.get_mut(&shard) {
            lease.epoch = self.epoch;
            lease.recorded = lease.in_use;
        }
        Ok(self.epoch)
    }

    /// Whether spending `amount` starts a new generation of a lease that is
    /// never idle: only an idle one starts anew when it retires.
    #[must_use]
    pub fn outgrows(&self, shard: u64, amount: u64) -> bool {
        let over = |count: u64| count.saturating_add(amount) > MAX_RECORDED;
        self.leases
            .get(&shard)
            .is_some_and(|lease| over(lease.recorded) && !over(lease.in_use))
    }

    /// Reservation ids for a spend of `amount` on a lease of `epoch`, in
    /// Elixir's `flr1:<epoch>:<batch>:<n>` form.
    fn reservation_ids(&self, shard: u64, epoch: u64, amount: u64) -> Vec<Vec<u8>> {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(&self.scope);
        hasher.update(shard.to_be_bytes());
        hasher.update(self.batches.saturating_add(1).to_be_bytes());
        let digest = hasher.finalize();
        let batch = crate::routing::base64url_nopad(digest.get(..16).unwrap_or(&digest));
        (1..=amount)
            .map(|index| format!("flr1:{epoch}:{batch}:{index}").into_bytes())
            .collect()
    }

    /// `CreditLease.spend/4` under ids generated for the lease generation
    /// read before the spend. Validates availability and bounds before hashing
    /// reservation ids, avoiding wasted SHA-256 and allocations on refusals.
    fn spend(
        &mut self,
        shard: u64,
        amount: u64,
        (now, ttl, epoch): (u64, Option<u64>, u64),
    ) -> Result<SpendFast, FlowError> {
        let Some(held) = self.leases.get(&shard) else {
            return Err(self.exhausted(shard, amount));
        };
        if held.epoch != epoch {
            return Err(rejected("ERR flow limit lease generation changed"));
        }
        if held.last_spend_at_ms.is_some_and(|last| now < last) {
            return Err(rejected(
                "ERR flow limit now_ms cannot precede last_spend_at_ms",
            ));
        }
        if held.available < amount {
            return Err(self.exhausted(shard, amount));
        }
        let epoch = if self.outgrows(shard, amount) {
            self.start_generation(shard)?
        } else {
            epoch
        };
        let ids = self.reservation_ids(shard, epoch, amount);
        let lease = self.leases.get_mut(&shard).ok_or(FlowError::Unavailable)?;
        lease.available = lease.available.saturating_sub(amount);
        lease.in_use = lease.in_use.saturating_add(amount);
        lease.last_spend_at_ms = Some(now);
        if let Some(ttl) = ttl {
            lease.expires_at_ms = lease.expires_at_ms.max(now.saturating_add(ttl));
        }
        lease.recorded = lease.recorded.saturating_add(amount);
        lease.active.extend(ids.iter().cloned());
        let expires = lease.expires_at_ms;
        let lease_available = lease.available;
        self.batches = self.batches.saturating_add(1);
        Ok(SpendFast {
            ids,
            expires,
            lease_available,
            owner_free: self.free,
        })
    }

    /// Releases the given ids in use on the shard's lease, then retires
    /// its generation once nothing is in use. Reports whether the owner
    /// changed even when the retirement is refused, so that the release is
    /// still stored, as a refusal that changed the owner is.
    fn release<B: AsRef<[u8]>>(&mut self, shard: u64, ids: &[B]) -> (Result<(), FlowError>, bool) {
        let Some(lease) = self.leases.get_mut(&shard) else {
            return (Ok(()), false);
        };
        let freed = ids
            .iter()
            .filter(|id| lease.active.remove(id.as_ref()))
            .count();
        let released = u64::try_from(freed).unwrap_or(u64::MAX).min(lease.in_use);
        lease.in_use = lease.in_use.saturating_sub(released);
        lease.available = lease.available.saturating_add(released);
        let mut changed = freed > 0 || released > 0;
        changed |= self.rebalance();
        match self.retire(shard) {
            Ok(retired) => (Ok(()), changed || retired),
            Err(error) => (Err(error), changed),
        }
    }
}
