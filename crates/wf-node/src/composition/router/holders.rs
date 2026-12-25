//! Shard-holder discovery, single-shard fast-routing, due-first filtering, and
//! cross-shard priority/expiry summaries for [`super::Router`].

use std::borrow::Cow;
use std::sync::atomic::Ordering;

use wf_application::commands::queue::{ClaimFlows, Partition};

use crate::supervision::shard::ShardSummary;

use super::{Router, ShardLink};

impl Router {
    /// Returns the sole owning shard when a claim can touch at most one shard
    /// right now without allocating a `Vec`: either all explicit `partitions`
    /// hash to one shard, or (when unfiltered) exactly one shard currently
    /// holds matching indexed work.
    pub(crate) fn single_owner_shard(
        &self,
        request: &ClaimFlows,
        partitions: Option<&[Partition]>,
    ) -> Option<usize> {
        if let Some(partitions) = partitions {
            let first = self.route(partitions.first()?);
            return partitions
                .iter()
                .skip(1)
                .all(|partition| self.route(partition) == first)
                .then_some(first);
        }
        let running = request.running_only();
        let reclaim = request.reclaim.is_some();
        let bit = ShardSummary::type_bit(&request.flow_type);
        let mut found: Option<usize> = None;
        for (index, shard) in self.shards.iter().enumerate() {
            let has_ready = !running && shard.summary.has_ready_bucket(bit, request.priority);
            let has_leased = (running || reclaim) && shard.summary.has_leased_bucket(bit);
            if !has_ready && !has_leased {
                continue;
            }
            if found.is_some() {
                return None;
            }
            found = Some(index);
        }
        found
    }

    /// Zero-allocation check for whether at least one shard may currently hold
    /// Flows matching `request` and `partitions`.
    pub(crate) fn has_holder_shard(
        &self,
        request: &ClaimFlows,
        partitions: Option<&[Partition]>,
    ) -> bool {
        if let Some(partitions) = partitions {
            return !partitions.is_empty();
        }
        let running = request.running_only();
        let reclaim = request.reclaim.is_some();
        let bit = ShardSummary::type_bit(&request.flow_type);
        self.shards.iter().any(|shard| {
            (!running && shard.summary.has_ready_bucket(bit, request.priority))
                || ((running || reclaim) && shard.summary.has_leased_bucket(bit))
        })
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

    /// The shards with a running Flow whose lease ended by `now`.
    pub(crate) fn with_ended_leases(&self, now: u64) -> Vec<usize> {
        let ended = |link: &ShardLink| link.summary.expiry.load(Ordering::Relaxed) <= now;
        let shards = self.shards.iter().enumerate();
        shards
            .filter_map(|(index, link)| ended(link).then_some(index))
            .collect()
    }

    /// Borrows `holders` directly when no due-first filter applies, avoiding a
    /// clone when `holders` is still needed if the fused path declines.
    pub(crate) fn due_first_ref<'a>(
        &self,
        request: &ClaimFlows,
        partitions: bool,
        holders: &'a [(usize, u64)],
    ) -> Cow<'a, [(usize, u64)]> {
        if partitions || request.running_only() || request.reclaim.is_none() {
            return Cow::Borrowed(holders);
        }
        let bit = ShardSummary::type_bit(&request.flow_type);
        let ready: Vec<(usize, u64)> = holders
            .iter()
            .filter_map(|(index, _)| {
                let summary = &self.shards.get(*index)?.summary;
                if !summary.has_ready_bucket(bit, request.priority) {
                    return None;
                }
                let count = summary.ready.load(Ordering::Relaxed).max(1);
                Some((*index, count))
            })
            .collect();
        if ready.is_empty() {
            Cow::Borrowed(holders)
        } else {
            Cow::Owned(ready)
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
        match self.due_first_ref(request, partitions, &holders) {
            Cow::Borrowed(_) => holders,
            Cow::Owned(ready) => ready,
        }
    }

    /// Whether a lease on some shard holding `flow_type`'s bucket has expired
    /// by `now`, as of the shards' last rounds.
    pub(crate) fn any_expired_for(&self, flow_type: &[u8], now: u64) -> bool {
        let bit = ShardSummary::type_bit(flow_type);
        self.shards.iter().any(|shard| {
            shard.summary.expiry.load(Ordering::Relaxed) <= now
                && shard.summary.has_leased_bucket(bit)
        })
    }

    /// Whether a claim over `holders` shards has them say what they hold
    /// before its limit is split: with priorities to choose between, so it
    /// takes its type's highest (audit gap G30), or partitions it prefers
    /// (ADR-050).
    pub(crate) fn peeks_first(&self, request: &ClaimFlows, holders: usize) -> bool {
        if holders < 2 {
            return false;
        }
        request.prefer.is_some()
            || (request.priority.is_none()
                && !request.running_only()
                && self.mixed_priorities_for(&request.flow_type))
    }

    /// Whether due-indexed Flows of more than one priority are held in
    /// `flow_type`'s 64-bucket slice, as of the shards' last rounds. A claim
    /// without a priority filter then peeks first, so it takes the highest
    /// priority its own Flows have (audit gaps G25, G30).
    pub(crate) fn mixed_priorities_for(&self, flow_type: &[u8]) -> bool {
        let bit = ShardSummary::type_bit(flow_type);
        let mut mask = 0_u8;
        for shard in &self.shards {
            mask |= shard.summary.ready_priority_mask_for(bit);
            if mask.count_ones() > 1 {
                return true;
            }
        }
        false
    }

    /// Per shard, the indexed Flows the claim may take: due-indexed Flows,
    /// plus leased ones when it reclaims, pruned by `request.flow_type`'s
    /// 64-bucket presence masks. Shards with none are left out.
    fn weights(&self, request: &ClaimFlows) -> Vec<(usize, u64)> {
        let running = request.running_only();
        let reclaim = request.reclaim.is_some();
        let bit = ShardSummary::type_bit(&request.flow_type);
        let mut out = Vec::with_capacity(self.shards.len());
        for (index, shard) in self.shards.iter().enumerate() {
            let has_ready = !running && shard.summary.has_ready_bucket(bit, request.priority);
            let has_leased = (running || reclaim) && shard.summary.has_leased_bucket(bit);
            if !has_ready && !has_leased {
                continue;
            }
            let ready = if has_ready {
                shard.summary.ready.load(Ordering::Relaxed).max(1)
            } else {
                0
            };
            let leased = if has_leased {
                shard.summary.leased.load(Ordering::Relaxed).max(1)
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
