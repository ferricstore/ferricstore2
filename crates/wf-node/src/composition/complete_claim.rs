//! Coordinated `FLOW.COMPLETE_AND_CLAIM` dispatch (ADR-036).
//!
//! Routes completion items once and claim holders once, admits the union of
//! touched shards once, and on ungoverned same-shard requests fuses completion
//! and first-round claim into a single [`Request::CompleteAndClaimPacked`]
//! (one shard inbox push, one backlog update, one `Finish`, zero join mutex),
//! falling back cleanly to `PackedRun` peek/park if the first shard runs short.

use std::sync::Arc;

use wf_application::commands::queue::{
    BatchOutcomes, ClaimFlows, CompleteAndClaimOutcome, PackedCompleteFlows, PackedCompleteItem,
    Partition, Reply, ServiceError, split_complete_and_claim,
};

use crate::supervision::completer::{OutcomeDone, OutcomeGather, OutcomeReply, ShardOutcomes};
use crate::supervision::shard::{CompleteAndClaimPackedRequest, PackedCompleteItems, Request};

use super::QueueNode;
use super::admission::Class;
use super::claim::{self, Blocking};
use super::credit::running;
use super::queue::{RoutedItems, send_to};
use super::router::{Router, WakeMask, first_round_shares};

enum RoutedCompletions {
    Empty,
    Single {
        shard: usize,
        data: Arc<[u8]>,
        items: PackedCompleteItems,
    },
    Multi {
        total: usize,
        data: Arc<[u8]>,
        per_shard: Vec<Vec<(usize, PackedCompleteItem, Partition)>>,
    },
}

impl RoutedCompletions {
    fn single_shard(&self) -> Option<usize> {
        match self {
            Self::Single { shard, .. } => Some(*shard),
            Self::Empty | Self::Multi { .. } => None,
        }
    }

    fn route(router: &Router, completions: PackedCompleteFlows) -> Self {
        let total = completions.items.len();
        if total == 0 {
            return Self::Empty;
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
            return Self::Single {
                shard,
                data,
                items: PackedCompleteItems::Shared(partition, items),
            };
        }
        match QueueNode::per_shard_by(router, total, items, |item| {
            Partition::for_new_flow(
                item.id.slice(&data),
                item.partition
                    .or(batch_partition)
                    .map(|span| span.slice(&data)),
            )
        }) {
            RoutedItems::Empty => Self::Empty,
            RoutedItems::Single(shard, items) => Self::Single {
                shard,
                data,
                items: PackedCompleteItems::PerItem(items),
            },
            RoutedItems::Multi(per_shard) => Self::Multi {
                total,
                data,
                per_shard,
            },
        }
    }

    fn dispatch_admitted(
        self,
        router: &Router,
        reply: OutcomeReply,
        mut wakes: Option<&mut WakeMask>,
    ) {
        match self {
            Self::Empty => OutcomeDone::Direct(reply).deliver(Ok(ShardOutcomes::AllOk(0))),
            Self::Single { shard, data, items } => send_to(
                router,
                shard,
                Request::CompletePacked {
                    data,
                    items,
                    done: OutcomeDone::Direct(reply),
                },
                wakes,
            ),
            Self::Multi {
                total,
                data,
                per_shard,
            } => {
                let parts = per_shard.iter().filter(|items| !items.is_empty()).count();
                if parts == 0 {
                    return OutcomeDone::Direct(reply).deliver(Ok(ShardOutcomes::AllOk(0)));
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
                        Request::CompletePacked {
                            data: Arc::clone(&data),
                            items: PackedCompleteItems::PerItem(items),
                            done: OutcomeDone::Gathered(Arc::clone(&gather)),
                        },
                        wakes.as_deref_mut(),
                    );
                }
            }
        }
    }
}

fn admit_union(
    router: &Router,
    grouped: &RoutedCompletions,
    holders: &[(usize, u64)],
) -> Result<(), ServiceError> {
    if let Some(shard) = grouped.single_shard()
        && holders.iter().all(|(holder, _)| *holder == shard)
    {
        return router.admit(std::iter::once(shard), Class::Other);
    }
    let mut touched = Vec::with_capacity(holders.len().saturating_add(4));
    match grouped {
        RoutedCompletions::Empty => {}
        RoutedCompletions::Single { shard, .. } => touched.push(*shard),
        RoutedCompletions::Multi { per_shard, .. } => {
            for (index, items) in per_shard.iter().enumerate() {
                if !items.is_empty() {
                    touched.push(index);
                }
            }
        }
    }
    touched.extend(holders.iter().map(|(index, _)| *index));
    touched.sort_unstable();
    touched.dedup();
    router.admit(touched, Class::Other)
}

fn should_precompute_shares(router: &Router, claim: &ClaimFlows, holders: &[(usize, u64)]) -> bool {
    if holders.is_empty() || claim::phased_applies(router, claim) {
        return false;
    }
    if holders.len() > 1
        && claim.priority.is_none()
        && claim::prefers_due(claim)
        && router.mixed_priorities_for(&claim.flow_type)
    {
        return false;
    }
    true
}

fn is_governed(router: &Router, claim: &ClaimFlows) -> bool {
    !router.held
        && (claim.records.is_some()
            || claim.governance.given
            || running::is_governed(&router.running, claim))
}

fn dispatch_fused(
    router: &Arc<Router>,
    shard: usize,
    (data, items): (Arc<[u8]>, PackedCompleteItems),
    (claim, partitions): (ClaimFlows, Option<Arc<[Partition]>>),
    reply: Reply<CompleteAndClaimOutcome>,
    wakes: Option<&mut WakeMask>,
) {
    let blocking = claim::blocking_from_ms(claim.block_ms);
    let epoch = if blocking == Blocking::No {
        0
    } else {
        router.waiters.epoch_for(&claim.flow_type)
    };
    let claim_arc = Arc::new(claim);
    let limit = claim_arc.limit;
    let weak_router = Arc::downgrade(router);
    let cb_claim = Arc::clone(&claim_arc);
    let cb_parts = partitions.clone();
    let req = Request::CompleteAndClaimPacked(Box::new(CompleteAndClaimPackedRequest {
        data,
        items,
        claim: claim_arc,
        claim_limit: limit,
        claim_partitions: partitions,
        done: Box::new(move |result| match result {
            Err(error) => reply(Ok(CompleteAndClaimOutcome {
                completed: Err(error.clone()),
                claimed: Err(error),
            })),
            Ok((outcomes, claimed)) => {
                let completed = Ok(outcomes.into_batch_outcomes());
                if claimed.len() >= limit {
                    return reply(Ok(CompleteAndClaimOutcome {
                        completed,
                        claimed: Ok(claimed),
                    }));
                }
                let Some(router) = weak_router.upgrade() else {
                    return reply(Ok(CompleteAndClaimOutcome {
                        completed,
                        claimed: Err(ServiceError::Unavailable),
                    }));
                };
                claim::continue_packed_short(
                    &router,
                    cb_claim,
                    cb_parts,
                    (blocking, epoch, shard),
                    claimed,
                    Box::new(move |claimed| {
                        reply(Ok(CompleteAndClaimOutcome { completed, claimed }));
                    }),
                );
            }
        }),
    }));
    send_to(router, shard, req, wakes);
}

impl QueueNode {
    pub(super) fn complete_packed_inner(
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
        let grouped = RoutedCompletions::route(router, completions);
        if let Err(error) = admit_union(router, &grouped, &[]) {
            return OutcomeDone::Direct(reply).fail(error);
        }
        grouped.dispatch_admitted(router, reply, wakes);
    }

    /// Dispatches a fused `FLOW.COMPLETE_AND_CLAIM`, deferring shard wakeups
    /// into `caller_wakes` when participating in a pipelined burst.
    pub(super) fn complete_and_claim_inner(
        &self,
        completions: PackedCompleteFlows,
        claim: ClaimFlows,
        reply: Reply<CompleteAndClaimOutcome>,
        caller_wakes: Option<&mut WakeMask>,
    ) {
        let Some(router) = self.router.as_ref() else {
            return reply(Err(ServiceError::Unavailable));
        };
        if let Err(error) = router.serving() {
            return reply(Err(error));
        }
        let grouped = RoutedCompletions::route(router, completions);
        let preferred = grouped.single_shard();
        let partitions: Option<Arc<[Partition]>> = claim
            .partitions
            .as_ref()
            .map(|names| names.iter().map(|name| Partition::parse(name)).collect());
        let holders = router.holders(&claim, partitions.as_deref());
        if let Err(error) = admit_union(router, &grouped, &holders) {
            return reply(Err(error));
        }
        if is_governed(router, &claim) {
            return self.complete_then_governed_claim(router, grouped, claim, reply);
        }
        let precomputed_shares = should_precompute_shares(router, &claim, &holders).then(|| {
            let due = router.due_first_ref(&claim, partitions.is_some(), &holders);
            let turn = router.next_claim_turn();
            first_round_shares(
                claim.limit,
                &due,
                turn,
                (partitions.is_some(), claim.any_partition),
                preferred,
            )
        });
        if let (RoutedCompletions::Single { shard, .. }, Some([(target, share)])) =
            (&grouped, precomputed_shares.as_deref())
            && *target == *shard
            && *share == claim.limit
        {
            if let RoutedCompletions::Single { shard, data, items } = grouped {
                dispatch_fused(
                    router,
                    shard,
                    (data, items),
                    (claim, partitions),
                    reply,
                    caller_wakes,
                );
            }
            return;
        }
        let plan = claim::ClaimPlan {
            partitions,
            holders,
            shares: precomputed_shares,
        };
        let (complete_reply, claim_reply) = split_complete_and_claim(reply);
        if let Some(wakes) = caller_wakes {
            grouped.dispatch_admitted(router, OutcomeReply::Batch(complete_reply), Some(wakes));
            claim::start_packed_routed(router, claim, plan, preferred, Some(wakes), claim_reply);
        } else {
            let mut wakes = WakeMask::default();
            grouped.dispatch_admitted(
                router,
                OutcomeReply::Batch(complete_reply),
                Some(&mut wakes),
            );
            claim::start_packed_routed(
                router,
                claim,
                plan,
                preferred,
                Some(&mut wakes),
                claim_reply,
            );
            router.flush_wakes(&mut wakes);
        }
    }

    /// Runs completions to durability before starting a governed claim so any
    /// released running-limit credits are immediately available to the claim.
    fn complete_then_governed_claim(
        &self,
        router: &Arc<Router>,
        grouped: RoutedCompletions,
        claim: ClaimFlows,
        reply: Reply<CompleteAndClaimOutcome>,
    ) {
        let router_cb = Arc::clone(router);
        let cache = Arc::clone(&self.credit_cache);
        let complete_reply: Reply<BatchOutcomes> = Box::new(move |completed| {
            super::credit::governed_claim_packed_with(
                &router_cb,
                &cache,
                claim,
                Box::new(move |claimed| {
                    reply(Ok(CompleteAndClaimOutcome { completed, claimed }));
                }),
            );
        });
        grouped.dispatch_admitted(router, OutcomeReply::Batch(complete_reply), None);
    }
}
