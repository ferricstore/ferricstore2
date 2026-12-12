//! Packed independent lifecycle mutation routing (`TRANSITION_MANY`,
//! `RETRY_MANY`, `FAIL_MANY`, `CANCEL_MANY`) on [`QueueNode`]: bypasses
//! `OutcomeGather` and per-item partition cloning on single-partition batches
//! and shares coalesced shard wakeups across pipelined bursts.

use std::sync::Arc;

use wf_application::commands::queue::{PackedMutationBatch, Partition, ServiceError};

use crate::supervision::completer::{OutcomeDone, OutcomeReply, ShardOutcomes};
use crate::supervision::shard::{MutatePackedRequest, PackedMutationItems, Request};

use super::QueueNode;
use super::admission::Class;
use super::queue::{dispatch_outcomes, send_to};
use super::router::WakeMask;

impl QueueNode {
    pub(super) fn mutate_packed_inner(
        &self,
        batch: PackedMutationBatch,
        reply: OutcomeReply,
        wakes: Option<&mut WakeMask>,
    ) {
        let Some(router) = self.router.as_ref() else {
            return OutcomeDone::Direct(reply).fail(ServiceError::Unavailable);
        };
        if let Err(error) = router.serving() {
            return OutcomeDone::Direct(reply).fail(error);
        }
        let total = batch.items.len();
        if total == 0 {
            return OutcomeDone::Direct(reply).deliver(Ok(ShardOutcomes::AllOk(0)));
        }
        let PackedMutationBatch {
            kind,
            data,
            from_state,
            to_state,
            partition: batch_partition,
            run_at_ms,
            now_ms,
            items,
        } = batch;
        let has_item_partition = items.iter().any(|item| item.partition.is_some());
        if !has_item_partition && let Some(span) = batch_partition {
            let partition = Partition::parse(span.slice(&data));
            let shard = router.route(&partition);
            if let Err(error) = router.admit(std::iter::once(shard), Class::Other) {
                return OutcomeDone::Direct(reply).fail(error);
            }
            send_to(
                router,
                shard,
                Request::MutatePacked(Box::new(MutatePackedRequest {
                    kind,
                    data,
                    from_state,
                    to_state,
                    run_at_ms,
                    now_ms,
                    items: PackedMutationItems::Shared(partition, items),
                    done: OutcomeDone::Direct(reply),
                })),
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
            |items, done| {
                Request::MutatePacked(Box::new(MutatePackedRequest {
                    kind,
                    data: Arc::clone(&data),
                    from_state,
                    to_state,
                    run_at_ms,
                    now_ms,
                    items: PackedMutationItems::PerItem(items),
                    done,
                }))
            },
        );
    }
}
