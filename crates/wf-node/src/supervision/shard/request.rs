//! What every shard request shares: its weight in the backlog (ADR-017),
//! exact/bounded framed WAL byte sizing, whether the node sends it itself or
//! it only reads, and its refusal.

mod estimate;

use wf_application::commands::queue::ServiceError;

use super::state::{Peeked, PolicyCommand};
use super::{ArchiveOp, Request};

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
            Self::CompleteAndClaimPacked(req) => req.items.len().saturating_add(1),
            Self::MutatePacked(req) => req.items.len(),
            Self::FlowBatch { items, .. } => items.len(),
            Self::RunSteps { items, .. } => items.len(),
            Self::ValueRead { refs, .. } => refs.len(),
            Self::Replay { items, .. } => items.len(),
            Self::Archive(op) => op.weight(),
            _ => 1,
        };
        items.max(1)
    }

    /// Whether the node sent it itself: a follower still handles it
    /// (ADR-018).
    pub(crate) const fn internal(&self) -> bool {
        match self {
            Self::Replay { .. }
            | Self::Live { .. }
            | Self::Quiet { .. }
            | Self::Policies { .. }
            | Self::Hold { .. }
            | Self::Export { .. }
            | Self::Install { .. }
            | Self::ForgetParts
            | Self::Capture(_)
            | Self::VerifyCold { .. }
            | Self::OldestDue { .. } => true,
            Self::Limit(op) => op.internal(),
            _ => false,
        }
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
            | Self::HistoryEncoded { .. }
            | Self::QueryEncoded { .. }
            | Self::VerifyCold { .. }
            | Self::Archive(ArchiveOp::Ready { .. })
            | Self::OldestDue { .. } => true,
            _ => false,
        }
    }

    /// Whether a client asked for it and it may change something, so that the
    /// log takes it. What the archiver asks for is little, and lets the disk
    /// go as the end of a retention does (ADR-068); a Flow that comes back is
    /// as much as any.
    pub(crate) fn changes(&self) -> bool {
        match self {
            Self::Peek { .. } => false,
            Self::Archive(op) => {
                matches!(op, ArchiveOp::Restore { .. } | ArchiveOp::Erase { .. })
            }
            _ => !self.internal() && !self.reads_only(),
        }
    }

    /// Answers it with `error` without running it.
    pub(crate) fn fail(self, error: ServiceError) {
        match self {
            Self::Create { done, .. }
            | Self::CreatePacked { done, .. }
            | Self::Complete { done, .. }
            | Self::CompletePacked { done, .. } => done.fail(error),
            Self::CompleteAndClaimPacked(req) => (req.done)(Err(error)),
            Self::MutatePacked(req) => req.done.fail(error),
            Self::Claim { done, .. } => done(Err(error)),
            Self::ClaimPacked { done, .. } => done(Err(error)),
            Self::Capture(capture) => (capture.done)(Err(error)),
            Self::Flow { done, .. } | Self::User { done, .. } => done(Err(error)),
            Self::Limit(op) => op.fail(error),
            Self::Archive(op) => op.fail(error),
            Self::GetEncoded { done, .. } => done(Err(error)),
            Self::HistoryEncoded { done, .. } => done(Err(error)),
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
            Self::Replay { done, .. }
            | Self::Live { done, .. }
            | Self::Raise { done, .. }
            | Self::Quiet { done } => {
                done(Err(error));
            }
            Self::Policies { done } => done(Err(error)),
            Self::Install { done, .. } | Self::Export { done, .. } => done(Err(error)),
            // Whoever asked goes on without this shard's answer.
            Self::ForgetParts | Self::Hold { .. } | Self::OldestDue { .. } => {}
            Self::VerifyCold { done } => done(Err(error)),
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
    use crate::supervision::shard::{PackedCompleteItems, PackedCreateItems};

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
            prefer: None,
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

    #[test]
    fn estimated_raw_bytes_matches_framed_start_and_claim_exactly() {
        use std::collections::BTreeMap;
        use wf_application::commands::flow::FlowCommand;
        use wf_application::commands::flow::create::CreateFlow;
        use wf_application::commands::flow::meta::Attributes;
        use wf_application::commands::flow::start::StartAndClaim;

        let part = Partition::Named(b"tenant-a".to_vec());
        let make_req = |payload: Option<Vec<u8>>| Request::Flow {
            command: Box::new(FlowCommand::StartAndClaim(Box::new(StartAndClaim {
                create: CreateFlow {
                    id: b"sc-1".to_vec(),
                    flow_type: b"jobs".to_vec(),
                    state: b"step1".to_vec(),
                    partition_key: Some(b"tenant-a".to_vec()),
                    payload,
                    parent_flow_id: None,
                    root_flow_id: None,
                    correlation_id: None,
                    idempotent: false,
                    now_ms: None,
                    run_at_ms: None,
                    priority: 2,
                    retention_ttl_ms: None,
                    max_active_ms: None,
                    history_hot_max_events: None,
                    history_max_events: None,
                    attributes: Attributes::new(),
                    state_meta: BTreeMap::new(),
                    values: BTreeMap::new(),
                    value_refs: BTreeMap::new(),
                    payload_ref: None,
                    reader: None,
                },
                worker: b"worker-9".to_vec(),
                lease_ms: 30_000,
            }))),
            partition: part.clone(),
            done: Box::new(|_| {}),
        };
        for payload in [Some(b"hello-world".to_vec()), None] {
            let mut ready = 0;
            let est = make_req(payload.clone()).estimated_raw_bytes(&mut ready, 0);
            let mut log = RoundLog::default();
            log.push_start_and_claim_raw(
                1_000,
                &part,
                b"sc-1",
                (b"jobs", b"step1", b"worker-9"),
                (30_000, 2),
                payload.as_deref(),
            );
            assert_eq!(est, log.raw_bytes.len());
        }
    }
}
