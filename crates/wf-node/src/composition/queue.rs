//! The queue fast path's service: creates and completions split by shard
//! and joined back in request order, and claims (ADR-011, ADR-013).

use std::sync::Arc;

use wf_application::commands::flow::fork;
use wf_application::commands::queue::{
    BatchOp, BatchOutcomes, ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome,
    MemberRole, PackedClaimedFlows, PackedCompleteFlows, PackedCreateFlows, PackedCreateItem,
    Partition, QueueService, Reply, Route, ServiceError,
};

use crate::supervision::completer::{OutcomeDone, OutcomeGather, OutcomeReply, ShardOutcomes};
use crate::supervision::shard::{PackedCompleteItems, PackedCreateItems, Request};

use super::QueueNode;
use super::admission::{Class, occupied};
use super::router::{Router, WakeMask};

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

fn send_to(router: &Router, index: usize, request: Request, wakes: Option<&mut WakeMask>) {
    if let Some(wakes) = wakes {
        router.send_deferred(index, request, wakes);
    } else {
        router.send(index, request);
    }
}

/// Dispatches non-empty per-shard buckets for an `ItemOutcome` batch, bypassing
/// `OutcomeGather` on single-shard batches.
fn dispatch_outcomes<T>(
    router: &Router,
    total: usize,
    per_shard: Vec<Vec<(usize, T, Partition)>>,
    class: Class,
    reply: OutcomeReply,
    mut wakes: Option<&mut WakeMask>,
    mut build: impl FnMut(Vec<(usize, T, Partition)>, OutcomeDone) -> Request,
) {
    let parts = per_shard.iter().filter(|items| !items.is_empty()).count();
    if parts == 0 {
        OutcomeDone::Direct(reply).deliver(Ok(ShardOutcomes::AllOk(0)));
        return;
    }
    if let Err(error) = router.admit(occupied(&per_shard), class) {
        OutcomeDone::Direct(reply).fail(error);
        return;
    }
    if parts == 1 {
        if let Some((index, items)) = per_shard
            .into_iter()
            .enumerate()
            .find(|(_, items)| !items.is_empty())
        {
            send_to(
                router,
                index,
                build(items, OutcomeDone::Direct(reply)),
                wakes,
            );
        }
        return;
    }
    let gather = Arc::new(OutcomeGather::new(total, parts, reply));
    for (index, items) in per_shard
        .into_iter()
        .enumerate()
        .filter(|(_, items)| !items.is_empty())
    {
        send_to(
            router,
            index,
            build(items, OutcomeDone::Gathered(Arc::clone(&gather))),
            wakes.as_deref_mut(),
        );
    }
}

impl QueueNode {
    fn create_packed_inner(
        &self,
        request: PackedCreateFlows,
        reply: OutcomeReply,
        wakes: Option<&mut WakeMask>,
    ) {
        let Some(router) = self.router.as_ref() else {
            return OutcomeDone::Direct(reply).fail(ServiceError::Unavailable);
        };
        if let Err(error) = router.serving() {
            return OutcomeDone::Direct(reply).fail(error);
        }
        let total = request.items.len();
        if total == 0 {
            return OutcomeDone::Direct(reply).deliver(Ok(ShardOutcomes::AllOk(0)));
        }
        if let Err(error) = fork::reject_reserved(request.flow_type(), request.partition()) {
            return OutcomeDone::Direct(reply).fail(error);
        }
        let has_item_partition = match check_packed_partitions(&request.data, &request.items) {
            Ok(any) => any,
            Err(error) => return OutcomeDone::Direct(reply).fail(error),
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
        if !has_item_partition && let Some(span) = batch_partition {
            let partition = Partition::parse(span.slice(&data));
            let shard = router.route(&partition);
            if let Err(error) = router.admit(std::iter::once(shard), Class::New) {
                return OutcomeDone::Direct(reply).fail(error);
            }
            send_to(
                router,
                shard,
                Request::CreatePacked {
                    data,
                    flow_type,
                    state,
                    run_at_ms,
                    priority,
                    items: PackedCreateItems::Shared(partition, items),
                    done: OutcomeDone::Direct(reply),
                },
                wakes,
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
            wakes,
            |items, done| Request::CreatePacked {
                data: Arc::clone(&data),
                flow_type,
                state,
                run_at_ms,
                priority,
                items: PackedCreateItems::PerItem(items),
                done,
            },
        );
    }

    fn complete_packed_inner(
        &self,
        completions: PackedCompleteFlows,
        reply: OutcomeReply,
        wakes: Option<&mut WakeMask>,
    ) {
        let Some(router) = self.router.as_ref() else {
            return OutcomeDone::Direct(reply).fail(ServiceError::Unavailable);
        };
        if let Err(error) = router.serving() {
            return OutcomeDone::Direct(reply).fail(error);
        }
        let total = completions.items.len();
        if total == 0 {
            return OutcomeDone::Direct(reply).deliver(Ok(ShardOutcomes::AllOk(0)));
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
                return OutcomeDone::Direct(reply).fail(error);
            }
            send_to(
                router,
                shard,
                Request::CompletePacked {
                    data,
                    items: PackedCompleteItems::Shared(partition, items),
                    done: OutcomeDone::Direct(reply),
                },
                wakes,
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
            wakes,
            |items, done| Request::CompletePacked {
                data: Arc::clone(&data),
                items: PackedCompleteItems::PerItem(items),
                done,
            },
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
            OutcomeReply::Vec(reply),
            None,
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
        self.create_packed_inner(request, OutcomeReply::Vec(reply), None);
    }

    fn create_many_packed_fast(&self, request: PackedCreateFlows, reply: Reply<BatchOutcomes>) {
        self.create_packed_inner(request, OutcomeReply::Batch(reply), None);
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
            OutcomeReply::Vec(reply),
            None,
            |items, done| Request::Complete { items, done },
        );
    }

    fn complete_many_packed(
        &self,
        completions: PackedCompleteFlows,
        reply: Reply<Vec<ItemOutcome>>,
    ) {
        self.complete_packed_inner(completions, OutcomeReply::Vec(reply), None);
    }

    fn complete_many_packed_fast(
        &self,
        completions: PackedCompleteFlows,
        reply: Reply<BatchOutcomes>,
    ) {
        self.complete_packed_inner(completions, OutcomeReply::Batch(reply), None);
    }

    fn dispatch_batch(&self, ops: &mut Vec<BatchOp>) {
        let mut wakes = WakeMask::default();
        for op in ops.drain(..) {
            match op {
                BatchOp::CreatePacked { request, reply } => {
                    self.create_packed_inner(request, OutcomeReply::Batch(reply), Some(&mut wakes));
                }
                BatchOp::CompletePacked { completions, reply } => {
                    self.complete_packed_inner(
                        completions,
                        OutcomeReply::Batch(reply),
                        Some(&mut wakes),
                    );
                }
            }
        }
        if let Some(router) = self.router.as_ref() {
            router.flush_wakes(&mut wakes);
        }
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
