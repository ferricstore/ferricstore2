//! Auto-lease and retry-spend transitions for strict governed claims.

use std::sync::Arc;

use wf_application::commands::flow::effect::denial::Field;
use wf_application::commands::queue::ServiceError;

use super::super::super::router::Router;
use super::super::{MAX_CHUNK, SpendReply, lease_command, send_lease, send_spend, spend_command};
use super::{GovernedRun, capture_credit_epoch, complete_strict_spend, handle_spend_refusal};

/// Bounded retries when another concurrent worker takes a freshly auto-leased
/// credit while the limit owner still reports free capacity.
const MAX_AUTO_LEASE_RETRIES: u8 = 32;

pub(super) fn auto_lease(router: &Arc<Router>, run: Box<GovernedRun>) {
    let Some(auto) = &run.governed.auto else {
        return handle_spend_refusal(router, run, ServiceError::Unavailable);
    };
    let command = lease_command(
        &run.governed,
        run.amount.max(auto.lease_size),
        (run.request.now_ms, run.request.lease_ms),
    );
    let scope = run.governed.scope.clone();
    send_lease(
        router,
        &scope,
        command,
        Box::new(move |result| after_auto_lease(run, result)),
    );
}

fn after_auto_lease(run: Box<GovernedRun>, result: Result<(u64, u64), ServiceError>) {
    let Some(router) = run.upgrade_router() else {
        return run.fail(ServiceError::Unavailable);
    };
    match result {
        Ok(_) => spend_after_lease(&router, run),
        Err(error) => handle_spend_refusal(&router, run, error),
    }
}

fn spend_after_lease(router: &Arc<Router>, mut run: Box<GovernedRun>) {
    capture_credit_epoch(router, &mut run);
    let command = spend_command(
        &run.governed,
        run.amount,
        (run.request.now_ms, run.request.lease_ms),
    );
    let scope = run.governed.scope.clone();
    send_spend(
        router,
        &scope,
        command,
        Box::new(move |result| after_retry_spend(run, result)),
    );
}

pub(in super::super) fn has_free_capacity(error: &ServiceError) -> bool {
    let ServiceError::Governance(denial) = error else {
        return false;
    };
    denial
        .fields
        .iter()
        .any(|(key, value)| *key == "free" && matches!(value, Field::Int(free) if *free > 0))
}

/// Whether a spend found no limit owner yet: a policy running limit's first
/// lease creates it (`decide.rs`), so the spend should lease, not fall back.
pub(in super::super) fn is_owner_missing(error: &ServiceError) -> bool {
    matches!(error, ServiceError::Rejected(text) if text == "ERR flow limit not found")
}

fn after_retry_spend(mut run: Box<GovernedRun>, result: Result<SpendReply, ServiceError>) {
    let Some(router) = run.upgrade_router() else {
        return run.fail(ServiceError::Unavailable);
    };
    match result {
        Ok(spent) => complete_strict_spend(&router, run, spent),
        Err(error)
            if run.amount <= MAX_CHUNK
                && run.lease_retries < MAX_AUTO_LEASE_RETRIES
                && has_free_capacity(&error) =>
        {
            run.lease_retries = run.lease_retries.saturating_add(1);
            auto_lease(&router, run);
        }
        Err(error) => handle_spend_refusal(&router, run, error),
    }
}
