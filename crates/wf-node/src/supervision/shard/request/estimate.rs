//! Exact (for Create/Complete) and bounded (for Claim/Mutate) framed WAL byte
//! estimates so shard rounds pre-reserve `RoundLog::raw_bytes` once without
//! reallocations or idle over-allocation.

use wf_application::commands::flow::FlowCommand;
use wf_application::commands::queue::{ByteSpan, ClaimFlows};

use super::super::{PackedCompleteItems, PackedCreateItems, PackedMutationItems, Request};

fn span_len(span: ByteSpan) -> usize {
    usize::try_from(span.len).unwrap_or(0)
}

fn opt_span_bytes(span: Option<ByteSpan>) -> usize {
    span.map_or(1, |s| span_len(s).saturating_add(5))
}

fn opt_vec_bytes(bytes: Option<&Vec<u8>>) -> usize {
    bytes.map_or(1, |b| b.len().saturating_add(5))
}

fn packed_create_raw_bytes(
    flow_type: ByteSpan,
    state: ByteSpan,
    run_at_ms: Option<u64>,
    items: &PackedCreateItems,
) -> usize {
    let opt_run = if run_at_ms.is_some() { 9_usize } else { 1 };
    let base = 30_usize
        .saturating_add(span_len(flow_type))
        .saturating_add(span_len(state))
        .saturating_add(opt_run);
    match items {
        PackedCreateItems::Shared(part, list) => {
            let fixed = base.saturating_add(part.name().len());
            list.iter().fold(0_usize, |total, item| {
                total
                    .saturating_add(fixed)
                    .saturating_add(span_len(item.id))
                    .saturating_add(opt_span_bytes(item.payload))
            })
        }
        PackedCreateItems::PerItem(list) => list.iter().fold(0_usize, |total, (_, item, part)| {
            total
                .saturating_add(base)
                .saturating_add(part.name().len())
                .saturating_add(span_len(item.id))
                .saturating_add(opt_span_bytes(item.payload))
        }),
    }
}

fn packed_complete_raw_bytes(items: &PackedCompleteItems) -> usize {
    match items {
        PackedCompleteItems::Shared(part, list) => {
            let fixed = 33_usize.saturating_add(part.name().len());
            list.iter().fold(0_usize, |total, item| {
                total
                    .saturating_add(fixed)
                    .saturating_add(span_len(item.id))
                    .saturating_add(span_len(item.lease_token))
                    .saturating_add(opt_span_bytes(item.result))
            })
        }
        PackedCompleteItems::PerItem(list) => {
            list.iter().fold(0_usize, |total, (_, item, part)| {
                total
                    .saturating_add(33)
                    .saturating_add(part.name().len())
                    .saturating_add(span_len(item.id))
                    .saturating_add(span_len(item.lease_token))
                    .saturating_add(opt_span_bytes(item.result))
            })
        }
    }
}

fn packed_mutate_raw_bytes(
    from_state: Option<ByteSpan>,
    to_state: Option<ByteSpan>,
    items: &PackedMutationItems,
) -> usize {
    let extra = 48_usize
        .saturating_add(from_state.map_or(0, span_len))
        .saturating_add(to_state.map_or(0, span_len));
    match items {
        PackedMutationItems::Shared(part, list) => {
            let fixed = extra.saturating_add(part.name().len());
            list.iter().fold(0_usize, |total, item| {
                total
                    .saturating_add(fixed)
                    .saturating_add(span_len(item.id))
                    .saturating_add(item.lease_token.map_or(0, span_len))
            })
        }
        PackedMutationItems::PerItem(list) => {
            list.iter().fold(0_usize, |total, (_, item, part)| {
                total
                    .saturating_add(extra)
                    .saturating_add(part.name().len())
                    .saturating_add(span_len(item.id))
                    .saturating_add(item.lease_token.map_or(0, span_len))
            })
        }
    }
}

fn claim_raw_bytes(
    request: &ClaimFlows,
    limit: usize,
    available_ready: &mut usize,
    available_leased: usize,
) -> usize {
    let pool = if request.reclaim.is_some() {
        available_ready.saturating_add(available_leased)
    } else {
        *available_ready
    };
    let take = limit.min(pool);
    *available_ready = available_ready.saturating_sub(take);
    if take == 0 {
        return 0;
    }
    let state_len = request.states.first().map_or(16, Vec::len);
    let per_item = 136_usize
        .saturating_add(state_len)
        .saturating_add(request.worker.len().saturating_mul(2));
    take.saturating_mul(per_item)
}

fn flow_command_raw_bytes(
    command: &FlowCommand,
    partition_len: usize,
    available_ready: &mut usize,
) -> usize {
    match command {
        FlowCommand::Create(create) => {
            *available_ready = available_ready.saturating_add(1);
            let opt_run = if create.run_at_ms.is_some() {
                9_usize
            } else {
                1
            };
            30_usize
                .saturating_add(partition_len)
                .saturating_add(create.id.len())
                .saturating_add(create.flow_type.len())
                .saturating_add(create.state.len())
                .saturating_add(opt_run)
                .saturating_add(opt_vec_bytes(create.payload.as_ref()))
        }
        FlowCommand::Mutate(mutation) => 72_usize
            .saturating_add(partition_len)
            .saturating_add(mutation.id.len())
            .saturating_add(mutation.lease_token.as_ref().map_or(0, Vec::len)),
        FlowCommand::Signal(signal) => 40_usize
            .saturating_add(partition_len)
            .saturating_add(signal.id.len())
            .saturating_add(signal.signal.len())
            .saturating_add(opt_vec_bytes(signal.transition_to.as_ref())),
        FlowCommand::StartAndClaim(start) => 42_usize
            .saturating_add(partition_len)
            .saturating_add(start.create.id.len())
            .saturating_add(start.create.flow_type.len())
            .saturating_add(start.create.state.len())
            .saturating_add(start.worker.len())
            .saturating_add(opt_vec_bytes(start.create.payload.as_ref())),
        _ => 0,
    }
}

impl Request {
    /// Exact (for Create/Complete) or bounded (for Claim) framed WAL byte size
    /// so the shard pre-reserves `RoundLog::raw_bytes` once per round with
    /// zero reallocations and zero wasted over-allocation on small/idle rounds.
    pub(crate) fn estimated_raw_bytes(
        &self,
        available_ready: &mut usize,
        available_leased: usize,
    ) -> usize {
        match self {
            Self::CreatePacked {
                flow_type,
                state,
                run_at_ms,
                items,
                ..
            } => {
                *available_ready = available_ready.saturating_add(items.len());
                packed_create_raw_bytes(*flow_type, *state, *run_at_ms, items)
            }
            Self::CompletePacked { items, .. } => packed_complete_raw_bytes(items),
            Self::CompleteAndClaimPacked(req) => packed_complete_raw_bytes(&req.items)
                .saturating_add(claim_raw_bytes(
                    &req.claim,
                    req.claim_limit,
                    available_ready,
                    available_leased,
                )),
            Self::MutatePacked(req) => {
                packed_mutate_raw_bytes(req.from_state, req.to_state, &req.items)
            }
            Self::Create {
                flow_type,
                state,
                run_at_ms,
                items,
                ..
            } => {
                *available_ready = available_ready.saturating_add(items.len());
                let opt_run = if run_at_ms.is_some() { 9_usize } else { 1 };
                let base = 30_usize
                    .saturating_add(flow_type.len())
                    .saturating_add(state.len())
                    .saturating_add(opt_run);
                items.iter().fold(0_usize, |total, (_, flow, part)| {
                    total
                        .saturating_add(base)
                        .saturating_add(part.name().len())
                        .saturating_add(flow.id.len())
                        .saturating_add(opt_vec_bytes(flow.payload.as_ref()))
                })
            }
            Self::Complete { items, .. } => items.iter().fold(0_usize, |total, (_, item, part)| {
                total
                    .saturating_add(33)
                    .saturating_add(part.name().len())
                    .saturating_add(item.id.len())
                    .saturating_add(item.lease_token.len())
                    .saturating_add(opt_vec_bytes(item.result.as_ref()))
            }),
            Self::ClaimPacked { request, limit, .. } | Self::Claim { request, limit, .. } => {
                claim_raw_bytes(request, *limit, available_ready, available_leased)
            }
            Self::Flow {
                command, partition, ..
            } => flow_command_raw_bytes(command, partition.name().len(), available_ready),
            _ => 0,
        }
    }
}
