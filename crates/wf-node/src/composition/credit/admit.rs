//! Starting a governed claim: the explicit options checked as
//! `optional_governance_limit/8` checks them, or the type's running-limit
//! rules, then the claim queued for the schedule thread.

use std::sync::Arc;

use wf_application::commands::queue::{
    ClaimFlows, ClaimedFlow, PackedClaimedFlows, Reply, ServiceError,
};

use super::super::QueueNode;
use super::super::claim;
use super::super::router::Router;
use super::{Governed, run, running};
use crate::supervision::scheduler::Job;

fn wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| u64::try_from(elapsed.as_millis()).ok())
        .unwrap_or(0)
}

/// Runs a governed or record-returning claim using `router`, `cache`, and
/// `schedule_jobs` without needing a reference to `QueueNode`.
pub(in crate::composition) fn governed_claim_packed_with(
    router: &Arc<Router>,
    cache: &super::Cache,
    schedule_jobs: Option<&std::sync::mpsc::Sender<Job>>,
    request: ClaimFlows,
    reply: Reply<PackedClaimedFlows>,
) {
    if request.records.is_none()
        && !request.governance.given
        && running::governed(&router.running, &request, router.shards.len()).is_none()
    {
        return claim::start_packed(router, request, reply);
    }
    governed_claim_with(
        router,
        cache,
        schedule_jobs,
        request,
        Box::new(move |result| {
            reply(result.map(|flows| PackedClaimedFlows::from_unpacked(&flows)));
        }),
    );
}

fn governed_claim_with(
    router: &Arc<Router>,
    cache: &super::Cache,
    schedule_jobs: Option<&std::sync::mpsc::Sender<Job>>,
    request: ClaimFlows,
    reply: Reply<Vec<ClaimedFlow>>,
) {
    let shards = router.shards.len();
    if !request.governance.given {
        return match running::governed(&router.running, &request, shards) {
            Some(governed) => {
                governed_job_with(router, cache, schedule_jobs, request, governed, reply);
            }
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
    governed_job_with(router, cache, schedule_jobs, request, governed, reply);
}

fn governed_job_with(
    router: &Arc<Router>,
    cache: &super::Cache,
    schedule_jobs: Option<&std::sync::mpsc::Sender<Job>>,
    request: ClaimFlows,
    governed: Governed,
    reply: Reply<Vec<ClaimedFlow>>,
) {
    let cache = Arc::clone(cache);
    let router = Arc::downgrade(router);
    let job: Job = Box::new(move || {
        let result = router
            .upgrade()
            .map_or(Err(ServiceError::Unavailable), |router| {
                run(&router, request, &governed, &cache, wall_ms())
            });
        reply(result);
    });
    let Some(jobs) = schedule_jobs else {
        return job();
    };
    if let Err(returned) = jobs.send(job) {
        (returned.0)();
    }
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

    /// Runs a claim naming a limit on the schedule thread, after checking
    /// its options as `optional_governance_limit/8` does.
    pub(in crate::composition) fn governed_claim(
        &self,
        router: &Arc<Router>,
        request: ClaimFlows,
        reply: Reply<Vec<ClaimedFlow>>,
    ) {
        governed_claim_with(
            router,
            &self.credit_cache,
            self.schedule_jobs.as_ref(),
            request,
            reply,
        );
    }
}
