//! The queue fast path's service: creates and completions split by shard
//! and joined back in request order, and claims (ADR-011, ADR-013).

use std::sync::Arc;

use wf_application::commands::flow::fork;
use wf_application::commands::queue::{
    ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome, MemberRole, QueueService,
    Reply, Route, ServiceError,
};

use crate::supervision::completer::{OutcomeDone, OutcomeGather};
use crate::supervision::shard::Request;

use super::QueueNode;
use super::admission::{Class, occupied};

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
        // Only `FLOW.FORK` makes fork lanes (ADR-035): check `flow_type` once
        // for the batch, then only explicit partitions per item.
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
        let parts = per_shard.iter().filter(|items| !items.is_empty()).count();
        if let Err(error) = router.admit(occupied(&per_shard), Class::New) {
            return reply(Err(error));
        }
        let flow_type: Arc<[u8]> = Arc::from(flow_type);
        let state: Arc<[u8]> = Arc::from(state);
        if parts == 1 {
            if let Some((index, items)) = per_shard
                .into_iter()
                .enumerate()
                .find(|(_, items)| !items.is_empty())
            {
                router.send(
                    index,
                    Request::Create {
                        flow_type,
                        state,
                        run_at_ms,
                        priority,
                        items,
                        done: OutcomeDone::Direct(reply),
                    },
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
            router.send(
                index,
                Request::Create {
                    flow_type: Arc::clone(&flow_type),
                    state: Arc::clone(&state),
                    run_at_ms,
                    priority,
                    items,
                    done: OutcomeDone::Gathered(Arc::clone(&gather)),
                },
            );
        }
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
        let parts = per_shard.iter().filter(|items| !items.is_empty()).count();
        if parts == 0 {
            reply(Ok(Vec::new()));
            return;
        }
        if let Err(error) = router.admit(occupied(&per_shard), Class::Other) {
            return reply(Err(error));
        }
        if parts == 1 {
            if let Some((index, items)) = per_shard
                .into_iter()
                .enumerate()
                .find(|(_, items)| !items.is_empty())
            {
                router.send(
                    index,
                    Request::Complete {
                        items,
                        done: OutcomeDone::Direct(reply),
                    },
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
            router.send(
                index,
                Request::Complete {
                    items,
                    done: OutcomeDone::Gathered(Arc::clone(&gather)),
                },
            );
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
