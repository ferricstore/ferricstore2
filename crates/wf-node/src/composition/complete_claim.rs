//! Coordinated `FLOW.COMPLETE_AND_CLAIM` dispatch (ADR-036).
//!
//! On the ungoverned fast path, completion batches and initial claim shares
//! are pushed to shard inboxes under one shared [`WakeMask`] and woken in a
//! single `flush_wakes` pass, so every overlapping shard wakes once, applies
//! completions before claims in the same round, and commits both in one
//! `RoundLog` / `sync_data`.

use std::sync::Arc;

use wf_application::commands::queue::{
    ClaimFlows, CompleteAndClaimOutcome, PackedCompleteFlows, PackedCompleteItem, Partition, Reply,
    ServiceError, split_complete_and_claim,
};

use crate::supervision::completer::{OutcomeDone, OutcomeGather, OutcomeReply, ShardOutcomes};
use crate::supervision::shard::{PackedCompleteItems, Request};

use super::QueueNode;
use super::admission::Class;
use super::claim;
use super::credit::running;
use super::queue::{dispatch_outcomes, send_to};
use super::router::{Router, WakeMask};

fn completion_shards(router: &Router, completions: &PackedCompleteFlows) -> Vec<usize> {
    if completions.items.is_empty() {
        return Vec::new();
    }
    if let Some(span) = completions.partition
        && completions
            .items
            .iter()
            .all(|item| item.partition.is_none())
    {
        return vec![router.route(&Partition::parse(span.slice(&completions.data)))];
    }
    let mut shards: Vec<usize> = completions
        .items
        .iter()
        .map(|item| {
            let partition = Partition::for_new_flow(
                item.id.slice(&completions.data),
                item.partition
                    .or(completions.partition)
                    .map(|span| span.slice(&completions.data)),
            );
            router.route(&partition)
        })
        .collect();
    shards.sort_unstable();
    shards.dedup();
    shards
}

fn claim_shards(router: &Router, claim: &ClaimFlows) -> Vec<usize> {
    let partitions: Option<Vec<Partition>> = claim
        .partitions
        .as_ref()
        .map(|names| names.iter().map(|name| Partition::parse(name)).collect());
    router
        .holders(claim, partitions.as_deref())
        .into_iter()
        .map(|(index, _)| index)
        .collect()
}

fn dispatch_admitted_complete(
    router: &Router,
    total: usize,
    per_shard: Vec<Vec<(usize, PackedCompleteItem, Partition)>>,
    data: &Arc<[u8]>,
    reply: OutcomeReply,
    mut wakes: Option<&mut WakeMask>,
) {
    let parts = per_shard.iter().filter(|items| !items.is_empty()).count();
    if parts == 0 {
        OutcomeDone::Direct(reply).deliver(Ok(ShardOutcomes::AllOk(0)));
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
                Request::CompletePacked {
                    data: Arc::clone(data),
                    items: PackedCompleteItems::PerItem(items),
                    done: OutcomeDone::Direct(reply),
                },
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
            Request::CompletePacked {
                data: Arc::clone(data),
                items: PackedCompleteItems::PerItem(items),
                done: OutcomeDone::Gathered(Arc::clone(&gather)),
            },
            wakes.as_deref_mut(),
        );
    }
}

fn is_governed(router: &Router, claim: &ClaimFlows) -> bool {
    claim.records.is_some()
        || claim.governance.given
        || running::governed(&router.running, claim, router.shards.len()).is_some()
}

impl QueueNode {
    pub(super) fn complete_packed_inner(
        &self,
        completions: PackedCompleteFlows,
        reply: OutcomeReply,
        wakes: Option<&mut WakeMask>,
    ) {
        self.complete_packed_with_admit(completions, reply, wakes, true);
    }

    fn complete_packed_with_admit(
        &self,
        completions: PackedCompleteFlows,
        reply: OutcomeReply,
        wakes: Option<&mut WakeMask>,
        check_admit: bool,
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
            if check_admit && let Err(error) = router.admit(std::iter::once(shard), Class::Other) {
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
        if check_admit {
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
        } else {
            dispatch_admitted_complete(router, total, per_shard, &data, reply, wakes);
        }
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
        let mut touched = completion_shards(router, &completions);
        let preferred = (touched.len() == 1)
            .then(|| touched.first().copied())
            .flatten();
        touched.extend(claim_shards(router, &claim));
        touched.sort_unstable();
        touched.dedup();
        if let Err(error) = router.admit(touched, Class::Other) {
            return reply(Err(error));
        }

        if is_governed(router, &claim) {
            return self.complete_then_governed_claim(router, completions, claim, reply);
        }

        let (complete_reply, claim_reply) = split_complete_and_claim(reply);
        if let Some(wakes) = caller_wakes {
            self.complete_packed_with_admit(
                completions,
                OutcomeReply::Batch(complete_reply),
                Some(wakes),
                false,
            );
            claim::start_packed_deferred(router, claim, preferred, Some(wakes), claim_reply);
        } else {
            let mut wakes = WakeMask::default();
            self.complete_packed_with_admit(
                completions,
                OutcomeReply::Batch(complete_reply),
                Some(&mut wakes),
                false,
            );
            claim::start_packed_deferred(router, claim, preferred, Some(&mut wakes), claim_reply);
            router.flush_wakes(&mut wakes);
        }
    }

    /// Runs completions to durability before starting a governed claim so any
    /// released running-limit credits are immediately available to the claim.
    fn complete_then_governed_claim(
        &self,
        router: &Arc<Router>,
        completions: PackedCompleteFlows,
        claim: ClaimFlows,
        reply: Reply<CompleteAndClaimOutcome>,
    ) {
        let router = Arc::clone(router);
        let cache = Arc::clone(&self.credit_cache);
        let jobs = self.schedule_jobs.clone();
        let complete_reply: Reply<wf_application::commands::queue::BatchOutcomes> =
            Box::new(move |completed| {
                super::credit::governed_claim_packed_with(
                    &router,
                    &cache,
                    jobs.as_ref(),
                    claim,
                    Box::new(move |claimed| {
                        reply(Ok(CompleteAndClaimOutcome { completed, claimed }));
                    }),
                );
            });
        // The union of shards was admitted once above; admitting the
        // completion again could refuse it after the claim was let in.
        self.complete_packed_with_admit(
            completions,
            OutcomeReply::Batch(complete_reply),
            None,
            false,
        );
    }
}
