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
use super::{Governed, claim_run, running, wall_ms};

/// Reply sink for a governed claim: keeps packed claims packed end-to-end
/// without unpacking into `Vec<ClaimedFlow>`.
pub(super) enum ClaimReply {
    Unpacked(Reply<Vec<ClaimedFlow>>),
    Packed(Reply<PackedClaimedFlows>),
}

impl ClaimReply {
    pub(super) fn empty(self) {
        match self {
            Self::Unpacked(reply) => reply(Ok(Vec::new())),
            Self::Packed(reply) => reply(Ok(PackedClaimedFlows::new())),
        }
    }

    pub(super) fn fail(self, error: ServiceError) {
        match self {
            Self::Unpacked(reply) => reply(Err(error)),
            Self::Packed(reply) => reply(Err(error)),
        }
    }

    pub(super) fn claim_ungoverned(self, router: &Arc<Router>, request: ClaimFlows) {
        match self {
            Self::Unpacked(reply) => claim::start(router, request, None, reply),
            Self::Packed(reply) if request.records.is_none() => {
                claim::start_packed(router, request, reply);
            }
            Self::Packed(reply) => claim::start(
                router,
                request,
                None,
                Box::new(move |result| {
                    reply(result.map(|flows| PackedClaimedFlows::from_unpacked(&flows)));
                }),
            ),
        }
    }
}

fn start_explicit(
    router: &Arc<Router>,
    cache: &super::Cache,
    request: ClaimFlows,
    reply: ClaimReply,
) {
    let shards = router.shards.len();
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
            return reply.fail(ServiceError::rejected(
                "ERR flow governance_shard_id is outside the instance shard range".to_owned(),
            ));
        }
        _ => {
            return reply.fail(ServiceError::rejected(
                "ERR flow governance_limit_scope and governance_shard_id must be provided together"
                    .to_owned(),
            ));
        }
    };
    claim_run::start(router, request, governed, cache, wall_ms(), reply);
}

/// Runs a governed or record-returning claim using `router` and `cache`
/// without needing a reference to `QueueNode`, staying packed end-to-end when
/// `request.records` is absent.
pub(in crate::composition) fn governed_claim_packed_with(
    router: &Arc<Router>,
    cache: &super::Cache,
    request: ClaimFlows,
    reply: Reply<PackedClaimedFlows>,
) {
    if router.held {
        return ClaimReply::Packed(reply).claim_ungoverned(router, request);
    }
    if !request.governance.given {
        return match running::governed(&router.running, &request, router.shards.len()) {
            Some(governed) => {
                claim_run::start(
                    router,
                    request,
                    governed,
                    cache,
                    wall_ms(),
                    ClaimReply::Packed(reply),
                );
            }
            None if request.records.is_none() => claim::start_packed(router, request, reply),
            None => ClaimReply::Packed(reply).claim_ungoverned(router, request),
        };
    }
    start_explicit(router, cache, request, ClaimReply::Packed(reply));
}

fn governed_claim_with(
    router: &Arc<Router>,
    cache: &super::Cache,
    request: ClaimFlows,
    reply: Reply<Vec<ClaimedFlow>>,
) {
    if router.held {
        return ClaimReply::Unpacked(reply).claim_ungoverned(router, request);
    }
    if !request.governance.given {
        return match running::governed(&router.running, &request, router.shards.len()) {
            Some(governed) => claim_run::start(
                router,
                request,
                governed,
                cache,
                wall_ms(),
                ClaimReply::Unpacked(reply),
            ),
            None => claim::start(router, request, None, reply),
        };
    }
    start_explicit(router, cache, request, ClaimReply::Unpacked(reply));
}

impl QueueNode {
    /// Runs an ungoverned packed claim directly through [`claim::start_packed`]
    /// when `records` is absent, or runs a governed packed claim end-to-end
    /// through [`claim_run::start`].
    pub(in crate::composition) fn governed_claim_packed(
        &self,
        router: &Arc<Router>,
        request: ClaimFlows,
        reply: Reply<PackedClaimedFlows>,
    ) {
        governed_claim_packed_with(router, &self.credit_cache, request, reply);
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
