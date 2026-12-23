//! Zero-`ClaimRun` single-shard fast path for unpacked `FLOW.CLAIM_DUE`.

use std::sync::Arc;

use wf_application::commands::queue::{ClaimFlows, ClaimedFlow, Partition, Reply, ServiceError};

use crate::supervision::shard::Request;
use crate::supervision::shard::state::credit::CreditPool;

use super::super::admission::Class;
use super::super::router::Router;
use super::round::{ShardSet, blocking_from_ms};
use super::{Blocking, ClaimRun, peek};

pub(super) fn start_single_shard(
    router: &Arc<Router>,
    request: ClaimFlows,
    partitions: Option<Arc<[Partition]>>,
    credits: Option<Arc<CreditPool>>,
    shard: usize,
    reply: Reply<Vec<ClaimedFlow>>,
) {
    if let Err(error) = router.admit(std::iter::once(shard), Class::Other) {
        return reply(Err(error));
    }
    let blocking = blocking_from_ms(request.block_ms);
    let single_possible = partitions.is_some() || router.shards.len() <= 1;
    let limit = request.limit;
    if blocking == Blocking::No && single_possible {
        return router.send(
            shard,
            Request::Claim {
                request: Arc::new(request),
                limit,
                partitions,
                credits,
                done: reply,
            },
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
    let done: Reply<Vec<ClaimedFlow>> = Box::new(move |result| {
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
        let mut exhausted = ShardSet::none_of(router.shards.len());
        exhausted.mark(shard);
        let (claimed, failure) = match result {
            Ok(flows) => (flows, None),
            Err(error) => (Vec::new(), Some(error)),
        };
        let run = Box::new(ClaimRun {
            router: Arc::downgrade(&router),
            request: cb_request,
            partitions: cb_partitions,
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
            credits: cb_credits,
            woken: None,
        });
        peek(&router, run);
    });
    router.send(
        shard,
        Request::Claim {
            request,
            limit,
            partitions,
            credits,
            done,
        },
    );
}
