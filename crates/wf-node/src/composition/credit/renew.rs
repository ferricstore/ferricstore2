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

use crate::supervision::shard::{Done, RenewFirst, Request};

use super::super::router::Router;
use super::release;

/// Renews a governed Flow's credit lease on its limit's shard (audit G54),
/// then sends the extension back to the Flow's shard marked renewed; a
/// refused renewal (the lease lapsed, or no place is left) answers the
/// extension.
pub(crate) fn renew_first(router: Arc<OnceLock<Weak<Router>>>) -> RenewFirst {
    Arc::new(move |renewal, mut command, partition, done| {
        let Some(router) = router.get().and_then(Weak::upgrade) else {
            return done(Err(ServiceError::Unavailable));
        };
        if let FlowCommand::Mutate(mutation) = command.as_mut()
            && let Change::ExtendLease { renewed, .. } | Change::StepContinue { renewed, .. } =
                &mut mutation.change
        {
            *renewed = Some(renewal.given_back_until);
        }
        let Credit {
            scope,
            shard_id,
            reservation_id,
        } = renewal.credit;
        let again: Vec<Vec<u8>> = renewal
            .ended
            .then_some(reservation_id)
            .into_iter()
            .collect();
        let done = given_back_unless_extended(&router, (&scope, shard_id), again.clone(), done);
        let fields = Fields {
            ttl_ms: Some(renewal.lease_ms),
            now_ms: Some(renewal.now_ms),
            ids: again,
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

/// `done`, giving the place an extension took `again` back when it is refused:
/// another claim took the Flow meanwhile, and this one's worker has it no more.
fn given_back_unless_extended(
    router: &Arc<Router>,
    (scope, shard_id): (&[u8], u64),
    again: Vec<Vec<u8>>,
    done: Done<Term>,
) -> Done<Term> {
    if again.is_empty() {
        return done;
    }
    let (router, scope) = (Arc::downgrade(router), scope.to_vec());
    Box::new(move |extended| {
        if extended.is_err()
            && let Some(router) = router.upgrade()
        {
            release(&router, (&scope, shard_id), &again, None);
        }
        done(extended);
    })
}
