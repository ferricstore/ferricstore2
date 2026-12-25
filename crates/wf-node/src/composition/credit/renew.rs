//! Renewing a governed Flow's credit lease before its lease is extended
//! (audit G54), as Elixir's `maybe_renew_governance_limit/2`. A Flow whose own
//! lease had ended may have lost its place to another claim
//! ([`super::lost`]): it takes one again, or is not extended.

use std::sync::{Arc, OnceLock, Weak};

use wf_application::commands::flow::effect::Credit;
use wf_application::commands::flow::governance::Command as GovernanceCommand;
use wf_application::commands::flow::governance::limit::{self, Configuration, Fields, Op};
use wf_application::commands::flow::mutate::Change;
use wf_application::commands::flow::{FlowCommand, Term};
use wf_application::commands::queue::{Partition, ServiceError};

use crate::supervision::shard::state::Parts;
use crate::supervision::shard::state::credit::Renewal;
use crate::supervision::shard::{Done, LimitOp, RenewFirst, Request};

use super::super::router::Router;

/// Renews a governed Flow's credit lease on its limit's shard (audit G54),
/// then sends the extension back to the Flow's shard marked renewed; a
/// refused renewal (the lease lapsed, or no place is left) answers the
/// extension.
pub(crate) fn renew_first(router: Arc<OnceLock<Weak<Router>>>) -> RenewFirst {
    Arc::new(move |renewal, mut command, partition, done| {
        let Some(router) = router.get().and_then(Weak::upgrade) else {
            return done(Err(ServiceError::Unavailable));
        };
        let Renewal {
            credit,
            lease_ms,
            now_ms,
            again,
            released,
        } = renewal;
        let mut done = done;
        if let FlowCommand::Mutate(mutation) = command.as_mut() {
            if let Change::ExtendLease { renewed, .. } | Change::StepContinue { renewed, .. } =
                &mut mutation.change
            {
                *renewed = Some(released);
            }
            if again {
                let flow = (partition.clone(), mutation.id.clone());
                done = told_if_refused(&router, flow, credit.clone(), done);
            }
        }
        let Credit {
            scope,
            shard_id,
            reservation_id,
        } = credit;
        let fields = Fields {
            ttl_ms: Some(lease_ms),
            now_ms: Some(now_ms),
            ids: again.then_some(reservation_id).into_iter().collect(),
            ..Fields::default()
        };
        let limit_partition = Partition::parse(&scope);
        let renewal =
            limit::Command::internal(Op::Renew, scope, shard_id, fields, Configuration::default());
        let resend = Arc::downgrade(&router);
        router.send(
            router.route(&limit_partition),
            Request::Flow {
                command: Box::new(FlowCommand::Governance(Box::new(GovernanceCommand::Limit(
                    renewal,
                )))),
                partition: limit_partition,
                done: Box::new(move |renewed: Result<Term, ServiceError>| {
                    match (renewed, resend.upgrade()) {
                        (Ok(_), Some(router)) => router.send(
                            router.route(&partition),
                            Request::Flow {
                                command,
                                partition,
                                done,
                            },
                        ),
                        (Ok(_), None) => done(Err(ServiceError::Unavailable)),
                        (Err(error), _) => done(Err(error)),
                    }
                }),
            },
        );
    })
}

/// `done`, telling the shard of `flow` when the extension is refused for which
/// the place of `credit` was taken again: only that shard knows whether the Flow
/// has the place, as one that another extension of its worker got through for.
fn told_if_refused(
    router: &Arc<Router>,
    flow: Parts,
    credit: Credit,
    done: Done<Term>,
) -> Done<Term> {
    let router = Arc::downgrade(router);
    Box::new(move |extended| {
        if extended.is_err()
            && let Some(router) = router.upgrade()
        {
            let shard = router.route(&flow.0);
            let refused = LimitOp::NotExtended { flow, credit };
            router.send(shard, Request::Limit(refused));
        }
        done(extended);
    })
}
