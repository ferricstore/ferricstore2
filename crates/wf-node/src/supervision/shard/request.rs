//! What every shard request shares: its weight in the backlog (ADR-017),
//! exact/bounded framed WAL byte sizing, whether the node sends it itself or
//! it only reads, and its refusal.

use wf_application::commands::queue::{ByteSpan, ClaimFlows, ServiceError};

use super::state::{Peeked, PolicyCommand};
use super::{LimitOp, PackedCompleteItems, PackedCreateItems, PackedMutationItems, Request};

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

impl Request {
    /// The items it carries, at least one: its weight in the shard's
    /// backlog (ADR-017).
    pub(crate) fn weight(&self) -> usize {
        let items = match self {
            Self::Create { items, .. } => items.len(),
            Self::CreatePacked { items, .. } => items.len(),
            Self::CreateBatch { items, .. } => items.len(),
            Self::Complete { items, .. } => items.len(),
            Self::CompletePacked { items, .. } => items.len(),
            Self::MutatePacked(req) => req.items.len(),
            Self::FlowBatch { items, .. } => items.len(),
            Self::RunSteps { items, .. } => items.len(),
            Self::ValueRead { refs, .. } => refs.len(),
            Self::Replay { items, .. } => items.len(),
            _ => 1,
        };
        items.max(1)
    }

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
            _ => 0,
        }
    }

    /// Whether the node sent it itself: a follower still handles it
    /// (ADR-018).
    pub(crate) const fn internal(&self) -> bool {
        matches!(
            self,
            Self::Replay { .. }
                | Self::Live { .. }
                | Self::Quiet { .. }
                | Self::Policies { .. }
                | Self::Export { .. }
                | Self::Install { .. }
                | Self::Capture { .. }
        )
    }

    /// Whether it only reads, changing nothing: a follower answers it,
    /// once the node made sure the follower is current (ADR-018).
    pub(crate) fn reads_only(&self) -> bool {
        match self {
            Self::Flow { command, .. } => command.reads_only(),
            Self::Policy { command, .. } => matches!(command, PolicyCommand::Get(_)),
            Self::Read { .. }
            | Self::GovernanceList { .. }
            | Self::ValueRead { .. }
            | Self::GetEncoded { .. }
            | Self::QueryEncoded { .. } => true,
            _ => false,
        }
    }

    /// Answers it with `error` without running it.
    pub(crate) fn fail(self, error: ServiceError) {
        match self {
            Self::Create { done, .. }
            | Self::CreatePacked { done, .. }
            | Self::Complete { done, .. }
            | Self::CompletePacked { done, .. } => done.fail(error),
            Self::MutatePacked(req) => req.done.fail(error),
            Self::Claim { done, .. } => done(Err(error)),
            Self::ClaimPacked { done, .. } => done(Err(error)),
            Self::Capture { done, .. } => done(Err(error)),
            Self::Flow { done, .. } | Self::User { done, .. } => done(Err(error)),
            Self::Limit(op) => match op {
                LimitOp::Spend { done, .. } => done(Err(error)),
                LimitOp::Lease { done, .. } => done(Err(error)),
                LimitOp::ReleaseBatch { done, .. } => done(Err(error)),
            },
            Self::GetEncoded { done, .. } => done(Err(error)),
            Self::QueryEncoded { done, .. } => done(Err(error)),
            Self::FlowBatch { done, .. }
            | Self::CreateBatch { done, .. }
            | Self::RunSteps { done, .. } => done(Err(error)),
            Self::ValueRead { done, .. } => done(Err(error)),
            Self::Policy { done, .. } => done(Err(error)),
            Self::Cleanup { done, .. } => done(Err(error)),
            Self::Read { done, .. } => done(Err(error)),
            Self::GovernanceList { done, .. } => done(Err(error)),
            Self::Schedule { done, .. } => done(Err(error)),
            Self::Peek { done, .. } => done(Peeked::default()),
            Self::Replay { done, .. } | Self::Live { done, .. } | Self::Quiet { done } => {
                done(Err(error));
            }
            Self::Policies { done } => done(Err(error)),
            Self::Install { done, .. } | Self::Export { done, .. } => done(Err(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use wf_application::commands::queue::{
        ByteSpan, ClaimFlows, ClaimGovernance, PackedCompleteItem, PackedCreateItem, Partition,
    };

    use super::*;
    use crate::supervision::completer::{OutcomeDone, OutcomeReply};
    use crate::supervision::shard::command::RoundLog;

    fn noop_outcomes() -> OutcomeDone {
        OutcomeDone::Direct(OutcomeReply::Batch(Box::new(|_| {})))
    }

    #[test]
    fn estimated_raw_bytes_matches_framed_create_and_complete_exactly() {
        let part = Partition::Auto(7);
        let data: Arc<[u8]> = Arc::from(b"orderqueuedflow-1token-abcdef{\"ok\":true}".as_slice());
        let create = Request::CreatePacked {
            data: Arc::clone(&data),
            flow_type: ByteSpan::new(0, 5),
            state: ByteSpan::new(5, 6),
            run_at_ms: Some(123),
            priority: 1,
            items: PackedCreateItems::Shared(
                part.clone(),
                vec![PackedCreateItem {
                    id: ByteSpan::new(11, 6),
                    partition: None,
                    payload: Some(ByteSpan::new(29, 11)),
                }],
            ),
            done: noop_outcomes(),
        };
        let complete = Request::CompletePacked {
            data: Arc::clone(&data),
            items: PackedCompleteItems::Shared(
                part.clone(),
                vec![
                    PackedCompleteItem {
                        id: ByteSpan::new(11, 6),
                        partition: None,
                        lease_token: ByteSpan::new(17, 12),
                        fence: 2,
                        result: Some(ByteSpan::new(29, 11)),
                    },
                    PackedCompleteItem {
                        id: ByteSpan::new(11, 6),
                        partition: None,
                        lease_token: ByteSpan::new(17, 12),
                        fence: 3,
                        result: None,
                    },
                ],
            ),
            done: noop_outcomes(),
        };
        let mut ready = 0;
        let create_est = create.estimated_raw_bytes(&mut ready, 0);
        assert_eq!(ready, 1);
        let complete_est = complete.estimated_raw_bytes(&mut ready, 0);

        let mut create_log = RoundLog::default();
        create_log.push_create_raw(
            1000,
            &part,
            b"flow-1",
            (b"order", b"queued", Some(123), 1),
            Some(b"{\"ok\":true}"),
        );
        assert_eq!(create_est, create_log.raw_bytes.len());

        let mut complete_log = RoundLog::default();
        complete_log.push_complete_raw(
            1000,
            &part,
            b"flow-1",
            b"token-abcdef",
            2,
            Some(b"{\"ok\":true}"),
        );
        complete_log.push_complete_raw(1000, &part, b"flow-1", b"token-abcdef", 3, None);
        assert_eq!(complete_est, complete_log.raw_bytes.len());
    }

    #[test]
    fn estimated_raw_bytes_skips_empty_claim_and_sizes_nonempty_claim() {
        let req = Arc::new(ClaimFlows {
            flow_type: b"order".to_vec(),
            states: vec![b"queued".to_vec()],
            worker: vec![b'w'; 55],
            lease_ms: 30_000,
            limit: 500,
            priority: None,
            partitions: None,
            any_partition: false,
            reclaim: None,
            block_ms: None,
            cancellation: None,
            now_ms: None,
            records: None,
            governance: ClaimGovernance::default(),
        });
        let claim = Request::ClaimPacked {
            request: req,
            limit: 500,
            partitions: None,
            credits: None,
            done: Box::new(|_| {}),
        };
        let mut empty_ready = 0;
        assert_eq!(claim.estimated_raw_bytes(&mut empty_ready, 100), 0);

        let mut ready = 250;
        let est = claim.estimated_raw_bytes(&mut ready, 0);
        assert_eq!(ready, 0);
        assert!(est >= 250 * 230);
    }
}
