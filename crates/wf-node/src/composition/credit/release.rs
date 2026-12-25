//! Releasing credits of limits (ADR-014 step 15): those no Flow of a claim
//! took, those of Flows that left `running`, and those of places given back.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};

use wf_application::commands::flow::effect::Credit;
use wf_application::commands::flow::governance::policy::RUNNING_SCOPES;
use wf_application::commands::queue::Partition;

use crate::supervision::shard::{LimitOp, Releases, Request};

use super::super::router::{Router, WakeMask};
use super::MAX_CHUNK;
use super::running::SHARED_LEASE;

/// Releases credits across one or more `shard_id`s of `scope` in a single
/// shard request (and single WAL record), waking matching credit waiters once
/// durable.
fn release_batches(
    router: &Arc<Router>,
    scope: &[u8],
    batches: Vec<(u64, Vec<Vec<u8>>)>,
    wakes: &mut WakeMask,
) {
    if batches.is_empty() {
        return;
    }
    // Claims under a policy's limit wait for the one lease they all spend from,
    // whichever this Flow had on 0.2.13.
    let of_policy = scope.starts_with(RUNNING_SCOPES);
    let notify_counts: Vec<(u64, usize)> = batches
        .iter()
        .map(|(shard_id, ids)| (if of_policy { SHARED_LEASE } else { *shard_id }, ids.len()))
        .collect();
    let partition = Partition::parse(scope);
    let weak_router = Arc::downgrade(router);
    let notify_scope = scope.to_vec();
    let request = Request::Limit(LimitOp::ReleaseBatch {
        scope: scope.to_vec(),
        batches,
        done: Box::new(move |result| {
            if let Ok(free) = result
                && let Some(router) = weak_router.upgrade()
            {
                let free_usize = usize::try_from(free).unwrap_or(usize::MAX);
                router.running.credit_waiters.released_batch(
                    Some(&router.waiters),
                    &notify_scope,
                    &notify_counts,
                    free_usize,
                );
            }
        }),
    });
    router.send_deferred(router.route(&partition), request, wakes);
}

/// Releases credits on one shard lease of `scope` and wakes matching credit
/// waiters once durable.
pub(in crate::composition) fn release(
    router: &Arc<Router>,
    (scope, shard_id): (&[u8], u64),
    ids: &[Vec<u8>],
    _now: Option<u64>,
) {
    let chunk_size = usize::try_from(MAX_CHUNK).unwrap_or(1);
    let mut wakes = WakeMask::default();
    for batch in ids.chunks(chunk_size) {
        release_batches(router, scope, vec![(shard_id, batch.to_vec())], &mut wakes);
    }
    router.flush_wakes(&mut wakes);
}

fn push_chunked_batches(
    batches: &mut Vec<(u64, Vec<Vec<u8>>)>,
    shard_id: u64,
    ids: Vec<Vec<u8>>,
    chunk_size: usize,
) {
    if ids.len() <= chunk_size {
        batches.push((shard_id, ids));
        return;
    }
    for chunk in ids.chunks(chunk_size) {
        batches.push((shard_id, chunk.to_vec()));
    }
}

/// The shards' credit releaser.
pub(crate) fn releaser(router: Arc<OnceLock<Weak<Router>>>) -> Releases {
    Arc::new(move |credits| {
        if let Some(router) = router.get().and_then(Weak::upgrade) {
            release_all(&router, credits);
        }
    })
}

/// Releases `credits`, grouping all of a scope across shard leases into one
/// batched release per scope.
pub(crate) fn release_all(router: &Arc<Router>, credits: Vec<Credit>) {
    let mut by_scope: HashMap<Vec<u8>, HashMap<u64, Vec<Vec<u8>>>> = HashMap::new();
    for credit in credits {
        by_scope
            .entry(credit.scope)
            .or_default()
            .entry(credit.shard_id)
            .or_default()
            .push(credit.reservation_id);
    }
    let chunk_size = usize::try_from(MAX_CHUNK).unwrap_or(1);
    let mut wakes = WakeMask::default();
    for (scope, shards) in by_scope {
        let mut batches = Vec::with_capacity(shards.len());
        for (shard_id, ids) in shards {
            push_chunked_batches(&mut batches, shard_id, ids, chunk_size);
        }
        release_batches(router, &scope, batches, &mut wakes);
    }
    router.flush_wakes(&mut wakes);
}
