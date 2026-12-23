//! Entrypoints for packed claims (`start_packed`, `start_packed_with_credits`,
//! `start_packed_routed`, and `continue_packed_short` for short fused
//! `COMPLETE_AND_CLAIM` rounds), including the zero-`PackedRun` single-shard
//! fast path.

use std::sync::Arc;

use wf_application::commands::queue::{
    ClaimFlows, PackedClaimedFlows, Partition, Reply, ServiceError,
};

use crate::supervision::shard::Request;
use crate::supervision::shard::state::credit::CreditPool;

use super::super::super::admission::Class;
use super::super::super::router::{Router, WakeMask};
use super::super::round::{ShardSet, blocking_from_ms};
use super::super::{Blocking, phased};
use super::{PackedRun, attempt, claim_round, peek, send_to};

/// Pre-routed claim plan shared between `complete_claim` and `claim::packed`
/// to avoid re-parsing partitions, re-scanning holders, or re-consuming
/// `next_claim_turn`.
pub(crate) struct ClaimPlan {
    pub(crate) partitions: Option<Arc<[Partition]>>,
    pub(crate) holders: Vec<(usize, u64)>,
    pub(crate) shares: Option<Vec<(usize, usize)>>,
}

/// Starts a packed claim without attached record terms.
pub(crate) fn start_packed(
    router: &Arc<Router>,
    request: ClaimFlows,
    reply: Reply<PackedClaimedFlows>,
) {
    start_packed_inner(router, request, None, None, None, false, reply);
}

/// Starts a packed claim with an optional [`CreditPool`].
pub(crate) fn start_packed_with_credits(
    router: &Arc<Router>,
    request: ClaimFlows,
    credits: Option<Arc<CreditPool>>,
    reply: Reply<PackedClaimedFlows>,
) {
    start_packed_inner(router, request, credits, None, None, false, reply);
}

/// Starts an already-admitted ungoverned packed claim reusing pre-computed
/// [`ClaimPlan`] partitions, holders, and optional first-round shares.
pub(crate) fn start_packed_routed(
    router: &Arc<Router>,
    request: ClaimFlows,
    plan: ClaimPlan,
    preferred: Option<usize>,
    wakes: Option<&mut WakeMask>,
    reply: Reply<PackedClaimedFlows>,
) {
    start_packed_inner(
        router,
        request,
        None,
        Some((plan, preferred)),
        wakes,
        true,
        reply,
    );
}

/// Continues a fused same-shard `FLOW.COMPLETE_AND_CLAIM` whose first-round
/// shard returned fewer than `request.limit` Flows (marking `first_shard`
/// exhausted and peeking remaining shards or parking if blocking).
pub(crate) fn continue_packed_short(
    router: &Arc<Router>,
    request: Arc<ClaimFlows>,
    partitions: Option<Arc<[Partition]>>,
    (blocking, epoch, first_shard): (Blocking, u64, usize),
    claimed: PackedClaimedFlows,
    reply: Reply<PackedClaimedFlows>,
) {
    continue_packed_short_with(
        router,
        request,
        partitions,
        None,
        (blocking, epoch, first_shard),
        Ok(claimed),
        reply,
    );
}

fn continue_packed_short_with(
    router: &Arc<Router>,
    request: Arc<ClaimFlows>,
    partitions: Option<Arc<[Partition]>>,
    credits: Option<Arc<CreditPool>>,
    (blocking, epoch, first_shard): (Blocking, u64, usize),
    result: Result<PackedClaimedFlows, ServiceError>,
    reply: Reply<PackedClaimedFlows>,
) {
    let mut exhausted = ShardSet::none_of(router.shards.len());
    exhausted.mark(first_shard);
    let (claimed, failure) = match result {
        Ok(flows) => (flows, None),
        Err(error) => (PackedClaimedFlows::new(), Some(error)),
    };
    let run = Box::new(PackedRun {
        router: Arc::downgrade(router),
        request,
        partitions,
        credits,
        blocking,
        reply,
        claimed,
        failure,
        unknown: false,
        epoch,
        rounds: 1,
        exhausted,
        timed: ShardSet::none_of(router.shards.len()),
        due: None,
        woken: None,
    });
    peek(router, run, None);
}

fn start_packed_single_shard(
    router: &Arc<Router>,
    request: ClaimFlows,
    partitions: Option<Arc<[Partition]>>,
    credits: Option<Arc<CreditPool>>,
    (shard, admitted): (usize, bool),
    wakes: Option<&mut WakeMask>,
    reply: Reply<PackedClaimedFlows>,
) {
    if !admitted && let Err(error) = router.admit(std::iter::once(shard), Class::Other) {
        return reply(Err(error));
    }
    let blocking = blocking_from_ms(request.block_ms);
    let single_possible = partitions.is_some() || router.shards.len() <= 1;
    let limit = request.limit;
    if blocking == Blocking::No && single_possible {
        return send_to(
            router,
            shard,
            Request::ClaimPacked {
                request: Arc::new(request),
                limit,
                partitions,
                credits,
                done: reply,
            },
            wakes,
        );
    }
    let epoch = if blocking == Blocking::No {
        0
    } else {
        router.waiters.epoch_for(&request.flow_type)
    };
    let request = Arc::new(request);
    let weak_router = Arc::downgrade(router);
    let cb_request = Arc::clone(&request);
    let cb_partitions = partitions.clone();
    let cb_credits = credits.clone();
    let done: Reply<PackedClaimedFlows> = Box::new(move |result| {
        if let Ok(flows) = &result
            && (flows.len() >= limit || (single_possible && !flows.is_empty()))
        {
            return reply(result);
        }
        // Other shards may follow a refusal, but not a round that may have
        // claimed Flows it could not name (`round::answer`).
        if (single_possible && result.is_err()) || matches!(result, Err(ServiceError::Unavailable))
        {
            return reply(result);
        }
        let Some(router) = weak_router.upgrade() else {
            return reply(Err(ServiceError::Unavailable));
        };
        continue_packed_short_with(
            &router,
            cb_request,
            cb_partitions,
            cb_credits,
            (blocking, epoch, shard),
            result,
            reply,
        );
    });
    send_to(
        router,
        shard,
        Request::ClaimPacked {
            request,
            limit,
            partitions,
            credits,
            done,
        },
        wakes,
    );
}

fn start_packed_inner(
    router: &Arc<Router>,
    request: ClaimFlows,
    credits: Option<Arc<CreditPool>>,
    planned: Option<(ClaimPlan, Option<usize>)>,
    wakes: Option<&mut WakeMask>,
    admitted: bool,
    reply: Reply<PackedClaimedFlows>,
) {
    if phased::applies(router, &request) {
        return super::super::start(
            router,
            request,
            credits,
            Box::new(move |result| {
                reply(result.map(|flows| PackedClaimedFlows::from_unpacked(&flows)));
            }),
        );
    }
    let (partitions, holders, shares, preferred) = if let Some((plan, pref)) = planned {
        (plan.partitions, plan.holders, plan.shares, pref)
    } else {
        let partitions: Option<Arc<[Partition]>> = request
            .partitions
            .as_ref()
            .map(|names| names.iter().map(|name| Partition::parse(name)).collect());
        if request.limit > 0
            && let Some(shard) = router.single_owner_shard(&request, partitions.as_deref())
        {
            return start_packed_single_shard(
                router,
                request,
                partitions,
                credits,
                (shard, admitted),
                wakes,
                reply,
            );
        }
        if request.block_ms.is_none() && !router.has_holder_shard(&request, partitions.as_deref()) {
            return reply(Ok(PackedClaimedFlows::new()));
        }
        let holders = router.holders(&request, partitions.as_deref());
        (partitions, holders, None, None)
    };
    if !admitted {
        let targets = holders.iter().map(|(index, _)| *index);
        if let Err(error) = router.admit(targets, Class::Other) {
            return reply(Err(error));
        }
    }
    let blocking = blocking_from_ms(request.block_ms);
    let epoch = if blocking == Blocking::No {
        0
    } else {
        router.waiters.epoch_for(&request.flow_type)
    };
    let exhausted = ShardSet::none_of(router.shards.len());
    let run = Box::new(PackedRun {
        router: Arc::downgrade(router),
        request: Arc::new(request),
        partitions,
        credits,
        blocking,
        reply,
        claimed: PackedClaimedFlows::new(),
        failure: None,
        unknown: false,
        epoch,
        rounds: 0,
        exhausted,
        timed: ShardSet::none_of(router.shards.len()),
        due: None,
        woken: None,
    });
    if let Some(shares) = shares {
        return claim_round(router, run, shares, wakes);
    }
    attempt(router, run, Some(holders), preferred, wakes);
}
