//! The queue fast path's service: creates and completions split by shard
//! and joined back in request order, and claims (ADR-011, ADR-013).

use std::sync::Arc;

use wf_application::commands::flow::fork;
use wf_application::commands::queue::{
    ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome, MemberRole,
    PackedClaimedFlows, PackedCompleteFlows, PackedCreateFlows, PackedCreateItem, Partition,
    QueueService, Reply, Route, ServiceError,
};

use crate::supervision::completer::{OutcomeDone, OutcomeGather};
use crate::supervision::shard::Request;

use super::QueueNode;
use super::admission::{Class, occupied};
use super::router::Router;

/// Checks per-item explicit partitions in a packed create batch for reserved
/// `#fork:` prefixes; returns whether any item carries its own partition.
fn check_packed_partitions(data: &[u8], items: &[PackedCreateItem]) -> Result<bool, ServiceError> {
    let mut any = false;
    for item in items {
        if let Some(span) = item.partition {
            any = true;
            fork::reject_reserved(&[], Some(span.slice(data)))?;
        }
    }
    Ok(any)
}

/// Dispatches non-empty per-shard buckets for an `ItemOutcome` batch, bypassing
/// `OutcomeGather` on single-shard batches.
fn dispatch_outcomes<T>(
    router: &Router,
    total: usize,
    per_shard: Vec<Vec<(usize, T, Partition)>>,
    class: Class,
    reply: Reply<Vec<ItemOutcome>>,
    mut build: impl FnMut(Vec<(usize, T, Partition)>, OutcomeDone) -> Request,
) {
    let parts = per_shard.iter().filter(|items| !items.is_empty()).count();
    if parts == 0 {
        reply(Ok(Vec::new()));
        return;
    }
    if let Err(error) = router.admit(occupied(&per_shard), class) {
        return reply(Err(error));
    }
    if parts == 1 {
        if let Some((index, items)) = per_shard
            .into_iter()
            .enumerate()
            .find(|(_, items)| !items.is_empty())
        {
            router.send(index, build(items, OutcomeDone::Direct(reply)));
        }
        return;
    }
    let gather = Arc::new(OutcomeGather::new(total, parts, reply));
    for (index, items) in per_shard
        .into_iter()
        .enumerate()
        .filter(|(_, items)| !items.is_empty())
    {
        router.send(
            index,
            build(items, OutcomeDone::Gathered(Arc::clone(&gather))),
        );
    }
}

impl QueueService for QueueNode {
    fn create(&self, request: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        let Some(router) = self.router.as_ref() else {
            return reply(Err(ServiceError::Unavailable));
        };
        if let Err(error) = router.serving() {
            return reply(Err(error));
        }
        let CreateFlows {
            flow_type,
            state,
            run_at_ms,
            priority,
            flows,
        } = request;
        let total = flows.len();
        if total == 0 {
            reply(Ok(Vec::new()));
            return;
        }
        if let Err(error) = fork::reject_reserved(&flow_type, None) {
            return reply(Err(error));
        }
        for flow in &flows {
            if let Some(partition) = flow.partition.as_deref()
                && let Err(error) = fork::reject_reserved(&[], Some(partition))
            {
                return reply(Err(error));
            }
        }
        let per_shard = Self::per_shard(router, total, flows, |flow| {
            (&flow.id, flow.partition.as_deref())
        });
        let flow_type: Arc<[u8]> = Arc::from(flow_type);
        let state: Arc<[u8]> = Arc::from(state);
        dispatch_outcomes(
            router,
            total,
            per_shard,
            Class::New,
            reply,
            |items, done| Request::Create {
                flow_type: Arc::clone(&flow_type),
                state: Arc::clone(&state),
                run_at_ms,
                priority,
                items,
                done,
            },
        );
    }

    fn create_many_packed(&self, request: PackedCreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        let Some(router) = self.router.as_ref() else {
            return reply(Err(ServiceError::Unavailable));
        };
        if let Err(error) = router.serving() {
            return reply(Err(error));
        }
        let total = request.items.len();
        if total == 0 {
            reply(Ok(Vec::new()));
            return;
        }
        if let Err(error) = fork::reject_reserved(request.flow_type(), request.partition()) {
            return reply(Err(error));
        }
        let has_item_partition = match check_packed_partitions(&request.data, &request.items) {
            Ok(any) => any,
            Err(error) => return reply(Err(error)),
        };
        let PackedCreateFlows {
            data,
            flow_type,
            state,
            partition: batch_partition,
            run_at_ms,
            priority,
            items,
        } = request;
        // Single-partition fast path: parse and route once for the whole batch.
        if !has_item_partition && let Some(span) = batch_partition {
            let partition = Partition::parse(span.slice(&data));
            let shard = router.route(&partition);
            if let Err(error) = router.admit(std::iter::once(shard), Class::New) {
                return reply(Err(error));
            }
            let placed = items
                .into_iter()
                .enumerate()
                .map(|(position, item)| (position, item, partition.clone()))
                .collect();
            router.send(
                shard,
                Request::CreatePacked {
                    data,
                    flow_type,
                    state,
                    run_at_ms,
                    priority,
                    items: placed,
                    done: OutcomeDone::Direct(reply),
                },
            );
            return;
        }
        let per_shard = Self::per_shard_by(router, total, items, |item| {
            Partition::for_new_flow(
                item.id.slice(&data),
                item.partition
                    .or(batch_partition)
                    .map(|span| span.slice(&data)),
            )
        });
        dispatch_outcomes(
            router,
            total,
            per_shard,
            Class::New,
            reply,
            |items, done| Request::CreatePacked {
                data: Arc::clone(&data),
                flow_type,
                state,
                run_at_ms,
                priority,
                items,
                done,
            },
        );
    }

    fn claim(&self, request: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
        match self.router.as_ref() {
            Some(router) if router.serving().is_err() => {
                reply(router.serving().map(|()| Vec::new()));
            }
            Some(router) => self.governed_claim(router, request, reply),
            None => reply(Err(ServiceError::Unavailable)),
        }
    }

    fn claim_due_packed(&self, request: ClaimFlows, reply: Reply<PackedClaimedFlows>) {
        match self.router.as_ref() {
            Some(router) if router.serving().is_err() => {
                reply(router.serving().map(|()| PackedClaimedFlows::new()));
            }
            Some(router) => self.governed_claim_packed(router, request, reply),
            None => reply(Err(ServiceError::Unavailable)),
        }
    }

    fn complete(&self, completions: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
        let Some(router) = self.router.as_ref() else {
            return reply(Err(ServiceError::Unavailable));
        };
        if let Err(error) = router.serving() {
            return reply(Err(error));
        }
        let total = completions.len();
        let per_shard = Self::per_shard(router, total, completions, |completion| {
            (&completion.id, completion.partition.as_deref())
        });
        dispatch_outcomes(
            router,
            total,
            per_shard,
            Class::Other,
            reply,
            |items, done| Request::Complete { items, done },
        );
    }

    fn complete_many_packed(
        &self,
        completions: PackedCompleteFlows,
        reply: Reply<Vec<ItemOutcome>>,
    ) {
        let Some(router) = self.router.as_ref() else {
            return reply(Err(ServiceError::Unavailable));
        };
        if let Err(error) = router.serving() {
            return reply(Err(error));
        }
        let total = completions.items.len();
        if total == 0 {
            reply(Ok(Vec::new()));
            return;
        }
        let PackedCompleteFlows {
            data,
            partition: batch_partition,
            items,
        } = completions;
        if let Some(span) = batch_partition
            && items.iter().all(|item| item.partition.is_none())
        {
            let partition = Partition::parse(span.slice(&data));
            let shard = router.route(&partition);
            if let Err(error) = router.admit(std::iter::once(shard), Class::Other) {
                return reply(Err(error));
            }
            let placed = items
                .into_iter()
                .enumerate()
                .map(|(position, item)| (position, item, partition.clone()))
                .collect();
            router.send(
                shard,
                Request::CompletePacked {
                    data,
                    items: placed,
                    done: OutcomeDone::Direct(reply),
                },
            );
            return;
        }
        let per_shard = Self::per_shard_by(router, total, items, |item| {
            Partition::for_new_flow(
                item.id.slice(&data),
                item.partition
                    .or(batch_partition)
                    .map(|span| span.slice(&data)),
            )
        });
        dispatch_outcomes(
            router,
            total,
            per_shard,
            Class::Other,
            reply,
            |items, done| Request::CompletePacked {
                data: Arc::clone(&data),
                items,
                done,
            },
        );
    }

    fn route(&self) -> Option<Route> {
        self.group.as_ref().and_then(super::replica::Group::route)
    }

    fn role(&self) -> MemberRole {
        self.group
            .as_ref()
            .map_or(MemberRole::Voter, super::replica::Group::role)
    }

    fn change_role(&self, member: u64, role: MemberRole, reply: Reply<()>) {
        match self.group.as_ref() {
            Some(group) => group.change_role(member, role, reply),
            None => reply(Err(ServiceError::rejected(
                "ERR this node is not in a group".to_owned(),
            ))),
        }
    }
}
