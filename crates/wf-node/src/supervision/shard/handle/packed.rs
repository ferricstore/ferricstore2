//! Packed batch handlers for shard requests (`CreatePacked`, `CompletePacked`,
//! `MutatePacked`), keeping all-OK hot paths allocation-free.

use super::super::super::completer::ShardOutcomes;
use super::super::command::RoundLog;
use super::super::state::{PackedMutationSpec, ShardState};
use super::super::{
    MutatePackedRequest, PackedCompleteItems, PackedCreateItems, PackedMutationItems,
};
use super::collect_outcomes;

/// Completes fast-path Flows directly from a shared packed byte slab.
pub(super) fn complete_packed(
    state: &mut ShardState,
    now: u64,
    data: &[u8],
    items: PackedCompleteItems,
    log: &mut RoundLog,
) -> ShardOutcomes {
    match items {
        PackedCompleteItems::PerItem(items) => {
            collect_outcomes(items.len(), items, |(position, item, partition)| {
                (
                    position,
                    state.complete_packed_into(now, data, &item, &partition, log),
                )
            })
        }
        PackedCompleteItems::Shared(partition, items) => collect_outcomes(
            items.len(),
            items.into_iter().enumerate(),
            |(position, item)| {
                (
                    position,
                    state.complete_packed_into(now, data, &item, &partition, log),
                )
            },
        ),
    }
}

/// Creates fast-path Flows directly from a shared packed byte slab.
pub(super) fn create_packed(
    state: &mut ShardState,
    now: u64,
    data: &[u8],
    shape: (&[u8], &[u8], Option<u64>, u8),
    items: PackedCreateItems,
    log: &mut RoundLog,
) -> ShardOutcomes {
    match items {
        PackedCreateItems::PerItem(items) => {
            collect_outcomes(items.len(), items, |(position, item, partition)| {
                (
                    position,
                    state.create_packed_into(now, data, shape, &item, partition, log),
                )
            })
        }
        PackedCreateItems::Shared(partition, items) => collect_outcomes(
            items.len(),
            items.into_iter().enumerate(),
            |(position, item)| {
                (
                    position,
                    state.create_packed_into(now, data, shape, &item, partition.clone(), log),
                )
            },
        ),
    }
}

/// Applies independent packed lifecycle mutations directly from a shared slab.
pub(super) fn mutate_packed(
    state: &mut ShardState,
    now: u64,
    req: MutatePackedRequest,
    log: &mut RoundLog,
) -> (super::super::super::completer::OutcomeDone, ShardOutcomes) {
    let spec = PackedMutationSpec {
        kind: req.kind,
        from_state: req.from_state,
        to_state: req.to_state,
        run_at_ms: req.run_at_ms,
        now_ms: req.now_ms,
    };
    let outcomes = match req.items {
        PackedMutationItems::PerItem(items) => {
            collect_outcomes(items.len(), items, |(position, item, partition)| {
                (
                    position,
                    state.mutate_packed_into(now, spec, &req.data, &item, &partition, log),
                )
            })
        }
        PackedMutationItems::Shared(partition, items) => collect_outcomes(
            items.len(),
            items.into_iter().enumerate(),
            |(position, item)| {
                (
                    position,
                    state.mutate_packed_into(now, spec, &req.data, &item, &partition, log),
                )
            },
        ),
    };
    (req.done, outcomes)
}
