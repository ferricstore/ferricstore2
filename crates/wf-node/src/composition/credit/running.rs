//! Running-Flow limits from Flow policies (ADR-014 step 15), as
//! `policy_governance_limit/7` reads them: a claim of a type whose policy
//! gives a claimed state `governance.limits.running` spends from the
//! type's `flow-running:` limit, leasing it on demand with the strictest
//! of the rules. The rules of every type are kept with the router, from
//! the policies at open and each policy set.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{PoisonError, RwLock};

use wf_application::commands::flow::governance::policy::{
    RunningLimit, running_limit, running_scope,
};
use wf_application::commands::flow::policy::Installed;
use wf_application::commands::queue::{ClaimFlows, Partition};

use super::{AutoLease, Governed};

/// One type's running-limit rules by state, with its policy generation.
pub(crate) struct RunningPolicy {
    generation: u64,
    rules: Vec<(Vec<u8>, RunningLimit)>,
}

/// Every type's running-limit rules, guarded by an atomic fast-path flag so
/// ungoverned claims never touch the global `RwLock`, plus the event-driven
/// credit-release waiter table for exhausted governed claims.
#[derive(Default)]
pub(crate) struct Running {
    has_rules: AtomicBool,
    policies: RwLock<HashMap<Vec<u8>, RunningPolicy>>,
    pub(crate) credit_waiters: super::waiters::CreditWaiters,
}

/// A policy's running-limit rules, if any state has one.
fn rules(installed: &Installed) -> Option<RunningPolicy> {
    let rules: Vec<(Vec<u8>, RunningLimit)> = installed
        .policy
        .states
        .iter()
        .filter_map(|(state, policy)| {
            let rule = running_limit(&policy.governance_term()?)?;
            Some((state.clone(), rule))
        })
        .collect();
    (!rules.is_empty()).then_some(RunningPolicy {
        generation: installed.generation,
        rules,
    })
}

/// The rules of the policies shard 0 holds at open.
pub(crate) fn opened(owner: Option<&crate::supervision::shard::state::ShardState>) -> Running {
    let running = Running::default();
    if let Some(owner) = owner {
        owner
            .policies()
            .for_each(|installed| install(&running, installed));
    }
    running
}

/// Keeps `installed`'s rules, replacing the type's earlier ones.
pub(crate) fn install(running: &Running, installed: &Installed) {
    let mut held = running
        .policies
        .write()
        .unwrap_or_else(PoisonError::into_inner);
    match rules(installed) {
        Some(policy) => {
            held.insert(installed.flow_type.clone(), policy);
        }
        None => {
            held.remove(&installed.flow_type);
        }
    }
    running.has_rules.store(!held.is_empty(), Ordering::Release);
}

/// Joins matching state rules in a single pass with zero heap allocation:
/// returns `(min_limit, min_lease_size, any_strict)`.
fn join_rules(
    rules: &[(Vec<u8>, RunningLimit)],
    states: &[Vec<u8>],
    amount: u64,
) -> Option<(u64, u64, bool)> {
    let mut joined: Option<(u64, u64, bool)> = None;
    for (state, rule) in rules {
        if !states.is_empty() && !states.contains(state) {
            continue;
        }
        let rule_lease = rule.lease_size.unwrap_or(amount);
        joined = Some(match joined {
            Some((limit, lease_size, strict)) => (
                limit.min(rule.limit),
                lease_size.min(rule_lease),
                strict || rule.strict,
            ),
            None => (rule.limit, rule_lease, rule.strict),
        });
    }
    joined
}

/// Zero-allocation check for whether any claimed state of `request` is
/// governed by a running-Flow limit policy.
pub(crate) fn is_governed(running: &Running, request: &ClaimFlows) -> bool {
    if !running.has_rules.load(Ordering::Acquire) {
        return false;
    }
    let held = running
        .policies
        .read()
        .unwrap_or_else(PoisonError::into_inner);
    let Some(policy) = held.get(&request.flow_type) else {
        return false;
    };
    policy
        .rules
        .iter()
        .any(|(state, _)| request.states.is_empty() || request.states.contains(state))
}

/// How the type's policy governs `request`: the claimed states' rules
/// joined (the lowest limit and lease size, strict if any rule is), or
/// `None` when no claimed state has one.
pub(crate) fn governed(running: &Running, request: &ClaimFlows, shards: usize) -> Option<Governed> {
    if !running.has_rules.load(Ordering::Acquire) {
        return None;
    }
    let amount = u64::try_from(request.limit).unwrap_or(u64::MAX);
    let (limit, lease_size, strict, config_version) = {
        let held = running
            .policies
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let policy = held.get(&request.flow_type)?;
        let (limit, lease_size, strict) = join_rules(&policy.rules, &request.states, amount)?;
        (
            limit,
            lease_size,
            strict,
            (policy.generation > 0).then_some(policy.generation),
        )
    };
    let scope = running_scope(&request.flow_type);
    // Elixir hashes the worker with `phash2`; this node with its routing
    // slot, so the lease shard id may differ.
    let slot = usize::from(Partition::slot_of_bytes(&request.worker));
    let shard_count = shards.max(1);
    Some(Governed {
        scope,
        shard_id: u64::try_from(slot.checked_rem(shard_count).unwrap_or(0)).unwrap_or(0),
        strict,
        auto: Some(AutoLease {
            lease_size,
            limit,
            shards: u64::try_from(shard_count).unwrap_or(1),
            config_version,
        }),
    })
}
