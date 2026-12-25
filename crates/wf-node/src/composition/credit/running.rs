//! Running-Flow limits from Flow policies (ADR-014 step 15), as
//! `policy_governance_limit/7` reads them: a claim of a type whose policy
//! gives a claimed state `governance.limits.running` spends from the
//! type's `flow-running:` limit, leasing it on demand with the strictest
//! of the rules.
//!
//! Ungoverned `flow_type`s reject lock-free via a 256-bit atomic bloom filter
//! (`present_mask`) even while other `flow_type`s carry active policies.
//! Governed lookups spread across 16 cache-line-isolated `RwLock` stripes
//! holding an immutable `Arc<PolicySnapshot>` (`foldhash` + precomputed scope)
//! so 1,000 concurrent workers never contend on one global `RwLock` line.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use foldhash::{HashMap, HashMapExt};
use wf_application::commands::flow::governance::policy::{
    RunningLimit, running_limit, running_scope,
};
use wf_application::commands::flow::policy::Installed;
use wf_application::commands::queue::{ClaimFlows, Partition};

use super::{AutoLease, Governed};

/// The one lease every worker of a type spends a policy's running limit from.
/// Under leases by worker, a credit given back stayed with the worker's lease,
/// and the others were refused until it ended (ADR-014, step 15d).
pub(super) const SHARED_LEASE: u64 = 0;

const POLICY_STRIPES: usize = 16;
const POLICY_STRIPE_MASK: usize = 15;

/// One type's running-limit rules by state, with its policy generation and
/// precomputed `flow-running:<type>` scope bytes.
#[derive(Clone)]
pub(crate) struct RunningPolicy {
    generation: u64,
    scope: Vec<u8>,
    rules: Vec<(Vec<u8>, RunningLimit)>,
}

#[derive(Default)]
struct PolicySnapshot {
    policies: HashMap<Vec<u8>, RunningPolicy>,
}

#[repr(align(64))]
struct PolicyStripe {
    snapshot: RwLock<Arc<PolicySnapshot>>,
}

impl PolicyStripe {
    fn new(snapshot: Arc<PolicySnapshot>) -> Self {
        Self {
            snapshot: RwLock::new(snapshot),
        }
    }
}

/// Every type's running-limit rules, guarded by a lock-free atomic flag and
/// 256-bit atomic presence filter plus 16 cache-line-padded reader stripes,
/// alongside the event-driven credit-release waiter table.
pub(crate) struct Running {
    has_rules: AtomicBool,
    present_mask: [AtomicU64; 4],
    writer: Mutex<HashMap<Vec<u8>, RunningPolicy>>,
    stripes: [PolicyStripe; POLICY_STRIPES],
    pub(crate) credit_waiters: super::waiters::CreditWaiters,
    /// Credits of approximate limits spent ahead of the claims they are for.
    pub(crate) ahead: super::Cache,
}

impl Default for Running {
    fn default() -> Self {
        let empty = Arc::new(PolicySnapshot::default());
        Self {
            has_rules: AtomicBool::new(false),
            present_mask: std::array::from_fn(|_| AtomicU64::new(0)),
            writer: Mutex::new(HashMap::new()),
            stripes: std::array::from_fn(|_| PolicyStripe::new(Arc::clone(&empty))),
            credit_waiters: super::waiters::CreditWaiters::default(),
            ahead: super::Cache::default(),
        }
    }
}

fn bloom_slot(flow_type: &[u8]) -> (usize, u64) {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for &byte in flow_type {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash ^= hash.wrapping_shr(33);
    hash = hash.wrapping_mul(0xff51_afd7_ed55_8ccd);
    hash ^= hash.wrapping_shr(33);
    let bit_idx = usize::try_from(hash & 255).unwrap_or(0);
    let word = bit_idx >> 6;
    let bit = 1_u64.wrapping_shl(u32::try_from(bit_idx & 63).unwrap_or(0));
    (word, bit)
}

fn may_have_policy(running: &Running, flow_type: &[u8]) -> bool {
    if !running.has_rules.load(Ordering::Acquire) {
        return false;
    }
    let (word, bit) = bloom_slot(flow_type);
    running
        .present_mask
        .get(word)
        .is_some_and(|slot| (slot.load(Ordering::Acquire) & bit) != 0)
}

fn reader_stripe<'a>(running: &'a Running, worker: &[u8]) -> Option<&'a PolicyStripe> {
    let idx = usize::from(Partition::slot_of_bytes(worker)) & POLICY_STRIPE_MASK;
    running.stripes.get(idx).or_else(|| running.stripes.first())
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
    (!rules.is_empty()).then(|| RunningPolicy {
        generation: installed.generation,
        scope: running_scope(&installed.flow_type),
        rules,
    })
}

/// The rules of the policies shard 0 holds at open; a member's shards start
/// empty, and it takes the rules when it leads ([`hold`]).
pub(crate) fn opened(owner: Option<&crate::supervision::shard::state::ShardState>) -> Running {
    let running = Running::default();
    if let Some(owner) = owner {
        hold(&running, owner.policies());
    }
    running
}

/// Keeps the rules of `policies`, all there are, in place of those held: a
/// follower applies policies to its shards alone, so a member that takes over
/// must do this before it serves.
pub(crate) fn hold<'a>(running: &Running, policies: impl Iterator<Item = &'a Arc<Installed>>) {
    let mut held = running
        .writer
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    *held = policies
        .filter_map(|installed| Some((installed.flow_type.clone(), rules(installed)?)))
        .collect();
    publish(running, &held);
}

/// Keeps `installed`'s rules, replacing the type's earlier ones; returns
/// whether `installed.flow_type` still carries at least one running limit.
pub(crate) fn install(running: &Running, installed: &Installed) -> bool {
    let mut held = running
        .writer
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let still_governed = if let Some(policy) = rules(installed) {
        held.insert(installed.flow_type.clone(), policy);
        true
    } else {
        held.remove(&installed.flow_type);
        false
    };
    publish(running, &held);
    still_governed
}

/// Shows claims the rules `held`.
fn publish(running: &Running, held: &HashMap<Vec<u8>, RunningPolicy>) {
    let mut mask = [0_u64; 4];
    for flow_type in held.keys() {
        let (word, bit) = bloom_slot(flow_type);
        if let Some(slot) = mask.get_mut(word) {
            *slot |= bit;
        }
    }
    let snapshot = Arc::new(PolicySnapshot {
        policies: held.clone(),
    });
    for stripe in &running.stripes {
        let mut guard = stripe
            .snapshot
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        *guard = Arc::clone(&snapshot);
    }
    for (slot, bits) in running.present_mask.iter().zip(mask) {
        slot.store(bits, Ordering::Release);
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
    if !may_have_policy(running, &request.flow_type) {
        return false;
    }
    let Some(stripe) = reader_stripe(running, &request.worker) else {
        return false;
    };
    let guard = stripe
        .snapshot
        .read()
        .unwrap_or_else(PoisonError::into_inner);
    let Some(policy) = guard.policies.get(&request.flow_type) else {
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
pub(crate) fn governed(running: &Running, request: &ClaimFlows) -> Option<Governed> {
    if !may_have_policy(running, &request.flow_type) {
        return None;
    }
    let amount = u64::try_from(request.limit).unwrap_or(u64::MAX);
    let (scope, limit, lease_size, strict, config_version) = {
        let stripe = reader_stripe(running, &request.worker)?;
        let guard = stripe
            .snapshot
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let policy = guard.policies.get(&request.flow_type)?;
        let (limit, lease_size, strict) = join_rules(&policy.rules, &request.states, amount)?;
        (
            policy.scope.clone(),
            limit,
            lease_size,
            strict,
            (policy.generation > 0).then_some(policy.generation),
        )
    };
    Some(Governed {
        scope,
        shard_id: SHARED_LEASE,
        strict,
        auto: Some(AutoLease {
            lease_size,
            limit,
            config_version,
        }),
    })
}
