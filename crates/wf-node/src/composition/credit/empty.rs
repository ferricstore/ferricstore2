//! Async empty-check phase for governed claims (`governed_claim_definitely_empty?/4`):
//! fans out `Request::Peek` across holder shards when credit spend is refused.

use std::sync::{Arc, Mutex, PoisonError};

use wf_application::commands::queue::{ClaimFlows, ClaimedFlow, Partition, Reply, ServiceError};

use crate::supervision::shard::Request;

use super::super::router::Router;

struct PeekGather {
    remaining: usize,
    empty: bool,
    error: Option<ServiceError>,
    reply: Option<Reply<Vec<ClaimedFlow>>>,
}

/// Checks asynchronously whether any holder shard could claim a Flow now;
/// answers `Ok(Vec::new())` if none can, otherwise answers with `error`.
pub(super) fn check(
    router: &Router,
    request: ClaimFlows,
    error: ServiceError,
    reply: Reply<Vec<ClaimedFlow>>,
) {
    let partitions: Option<Arc<[Partition]>> = request
        .partitions
        .as_ref()
        .map(|names| names.iter().map(|name| Partition::parse(name)).collect());
    let holders: Vec<usize> = router
        .holders(&request, partitions.as_deref())
        .into_iter()
        .map(|(index, _)| index)
        .collect();
    if holders.is_empty() {
        return reply(Ok(Vec::new()));
    }
    let limit = request.limit;
    let request = Arc::new(request);
    if let [index] = holders.as_slice() {
        router.send(
            *index,
            Request::Peek {
                request,
                limit,
                partitions,
                done: Box::new(move |peeked| {
                    if peeked.available == 0 {
                        reply(Ok(Vec::new()));
                    } else {
                        reply(Err(error));
                    }
                }),
            },
        );
        return;
    }
    let gather = Arc::new(Mutex::new(PeekGather {
        remaining: holders.len(),
        empty: true,
        error: Some(error),
        reply: Some(reply),
    }));
    for index in holders {
        let gather = Arc::clone(&gather);
        router.send(
            index,
            Request::Peek {
                request: Arc::clone(&request),
                limit,
                partitions: partitions.clone(),
                done: Box::new(move |peeked| arrive(&gather, peeked.available)),
            },
        );
    }
}

fn arrive(gather: &Mutex<PeekGather>, available: usize) {
    let finished = {
        let mut state = gather.lock().unwrap_or_else(PoisonError::into_inner);
        if available > 0 {
            state.empty = false;
        }
        state.remaining = state.remaining.saturating_sub(1);
        (state.remaining == 0).then(|| (state.empty, state.error.take(), state.reply.take()))
    };
    if let Some((empty, error, Some(reply))) = finished {
        if empty {
            reply(Ok(Vec::new()));
        } else {
            reply(Err(error.unwrap_or(ServiceError::Unavailable)));
        }
    }
}
