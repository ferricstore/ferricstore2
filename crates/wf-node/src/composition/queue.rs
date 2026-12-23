//! The queue fast path's service: creates and completions split by shard
//! and joined back in request order, and claims (ADR-011, ADR-013).

mod route;
pub(super) use route::{RoutedItems, route_items_by};

use std::sync::Arc;

use wf_application::commands::flow::fork;
use wf_application::commands::queue::{
    BatchOp, BatchOutcomes, ClaimFlows, ClaimedFlow, CompleteAndClaimOutcome, CompleteFlow,
    CreateFlows, FormatLevels, HeldBack, ItemOutcome, MemberRole, PackedClaimedFlows,
    PackedCompleteFlows, PackedCreateFlows, PackedCreateItem, PackedMutationBatch, Partition,
    QueueService, Reply, Route, ServiceError,
};

use crate::supervision::completer::{OutcomeDone, OutcomeGather, OutcomeReply, ShardOutcomes};
use crate::supervision::shard::{PackedCreateItems, Request};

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

pub(super) fn send_to(
    router: &Router,
    index: usize,
    request: Request,
    wakes: Option<&mut WakeMask>,
) {
    if let Some(wakes) = wakes {
        router.send_deferred(index, request, wakes);
    } else {
        router.send(index, request);
    }
}

/// Dispatches non-empty per-shard buckets for an `ItemOutcome` batch, bypassing
/// `OutcomeGather` on single-shard batches.
pub(super) fn dispatch_outcomes<T>(
    router: &Router,
    total: usize,
    grouped: RoutedItems<T>,
    class: Class,
    reply: OutcomeReply,
    mut wakes: Option<&mut WakeMask>,
    mut build: impl FnMut(Vec<(usize, T, Partition)>, OutcomeDone) -> Request,
) {
    match grouped {
        RoutedItems::Empty => OutcomeDone::Direct(reply).deliver(Ok(ShardOutcomes::AllOk(0))),
        RoutedItems::Single(index, items) => {
            if let Err(error) = router.admit(std::iter::once(index), class) {
                return OutcomeDone::Direct(reply).fail(error);
            }
            send_to(
                router,
                index,
                build(items, OutcomeDone::Direct(reply)),
                wakes,
            );
        }
        RoutedItems::Multi(per_shard) => {
            let parts = per_shard.iter().filter(|items| !items.is_empty()).count();
            if parts == 0 {
                return OutcomeDone::Direct(reply).deliver(Ok(ShardOutcomes::AllOk(0)));
            }
            if let Err(error) = router.admit(occupied(&per_shard), class) {
                return OutcomeDone::Direct(reply).fail(error);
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
            Some(router) if router.held && request.block_ms.is_none() => reply(Ok(Vec::new())),
            Some(router) if router.held => super::claim::start(router, request, None, reply),
            Some(router) => self.governed_claim(router, request, reply),
            None => reply(Err(ServiceError::Unavailable)),
        }
    }

    fn claim_due_packed(&self, request: ClaimFlows, reply: Reply<PackedClaimedFlows>) {
        match self.router.as_ref() {
            Some(router) if router.serving().is_err() => {
                reply(router.serving().map(|()| PackedClaimedFlows::new()));
            }
            Some(router) if router.held && request.block_ms.is_none() => {
                reply(Ok(PackedClaimedFlows::new()));
            }
            Some(router) if router.held => super::claim::start_packed(router, request, reply),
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

    fn complete_and_claim_packed(
        &self,
        completions: PackedCompleteFlows,
        claim: ClaimFlows,
        reply: Reply<CompleteAndClaimOutcome>,
    ) {
        self.complete_and_claim_inner(completions, claim, reply, None);
    }

    fn mutate_many_packed_fast(&self, batch: PackedMutationBatch, reply: Reply<BatchOutcomes>) {
        self.mutate_packed_inner(batch, OutcomeReply::Batch(reply), None);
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
                BatchOp::CompleteAndClaimPacked {
                    completions,
                    claim,
                    reply,
                } => {
                    self.complete_and_claim_inner(completions, *claim, reply, Some(&mut wakes));
                }
                BatchOp::MutatePacked { batch, reply } => {
                    self.mutate_packed_inner(batch, OutcomeReply::Batch(reply), Some(&mut wakes));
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

    fn format_levels(&self, reply: Reply<FormatLevels>) {
        self.group_levels(reply);
    }

    fn finalize_upgrade(&self, reply: Reply<Result<u16, HeldBack>>) {
        self.raise_to_target(reply);
    }
}
