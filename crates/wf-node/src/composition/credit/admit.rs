//! Starting a governed claim: the explicit options checked as
//! `optional_governance_limit/8` checks them, or the type's running-limit
//! rules, then dispatched asynchronously via shard callbacks.

use std::sync::Arc;

use wf_application::commands::queue::{
    ClaimFlows, ClaimedFlow, PackedClaimedFlows, Reply, ServiceError,
};

use super::super::QueueNode;
use super::super::claim;
use super::super::router::Router;
use super::{Governed, claim_run, running};
use crate::supervision::scheduler::Job;

fn wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| u64::try_from(elapsed.as_millis()).ok())
        .unwrap_or(0)
}

fn pack_reply(reply: Reply<PackedClaimedFlows>) -> Reply<Vec<ClaimedFlow>> {
    Box::new(move |result| {
        reply(result.map(|flows| PackedClaimedFlows::from_unpacked(&flows)));
    })
}

/// Runs a governed or record-returning claim using `router` and `cache`
/// without needing a reference to `QueueNode`.
pub(in crate::composition) fn governed_claim_packed_with(
    router: &Arc<Router>,
    cache: &super::Cache,
    _schedule_jobs: Option<&std::sync::mpsc::Sender<Job>>,
    request: ClaimFlows,
    reply: Reply<PackedClaimedFlows>,
) {
    if !request.governance.given {
        return match running::governed(&router.running, &request, router.shards.len()) {
            Some(governed) => {
                claim_run::start(
                    router,
                    request,
                    governed,
                    cache,
                    wall_ms(),
                    pack_reply(reply),
                );
            }
            None if request.records.is_none() => claim::start_packed(router, request, reply),
            None => claim::start(router, request, None, pack_reply(reply)),
        };
    }
    governed_claim_with(router, cache, request, pack_reply(reply));
}

fn governed_claim_with(
    router: &Arc<Router>,
    cache: &super::Cache,
    request: ClaimFlows,
    reply: Reply<Vec<ClaimedFlow>>,
) {
    let shards = router.shards.len();
    if !request.governance.given {
        return match running::governed(&router.running, &request, shards) {
            Some(governed) => claim_run::start(router, request, governed, cache, wall_ms(), reply),
            None => claim::start(router, request, None, reply),
        };
    }
    let governed = match (&request.governance.scope, request.governance.shard) {
        (Some(scope), Some(shard)) if usize::try_from(shard).is_ok_and(|shard| shard < shards) => {
            Governed {
                scope: scope.clone(),
                shard_id: u64::try_from(shard).unwrap_or(0),
                strict: false,
                auto: None,
            }
        }
        (Some(_), Some(_)) => {
            return reply(Err(ServiceError::rejected(
                "ERR flow governance_shard_id is outside the instance shard range".to_owned(),
            )));
        }
        _ => {
            return reply(Err(ServiceError::rejected(
                "ERR flow governance_limit_scope and governance_shard_id must be provided together"
                    .to_owned(),
            )));
        }
    };
    claim_run::start(router, request, governed, cache, wall_ms(), reply);
}

impl QueueNode {
    /// Runs an ungoverned packed claim directly through [`claim::start_packed`]
    /// when `records` is absent, falling back to [`Self::governed_claim`] when
    /// governance or record terms are needed.
    pub(in crate::composition) fn governed_claim_packed(
        &self,
        router: &Arc<Router>,
        request: ClaimFlows,
        reply: Reply<PackedClaimedFlows>,
    ) {
        governed_claim_packed_with(
            router,
            &self.credit_cache,
            self.schedule_jobs.as_ref(),
            request,
            reply,
        );
    }

    /// Runs a claim naming a limit asynchronously, after checking its options
    /// as `optional_governance_limit/8` does.
    pub(in crate::composition) fn governed_claim(
        &self,
        router: &Arc<Router>,
        request: ClaimFlows,
        reply: Reply<Vec<ClaimedFlow>>,
    ) {
        governed_claim_with(router, &self.credit_cache, request, reply);
    }
}
