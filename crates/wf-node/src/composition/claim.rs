//! One claim from request to reply (ADR-013).
//!
//! An attempt starts with the split weighted by indexed counts. When that
//! returns fewer Flows than the limit, the shards that may still have some
//! (not asked yet, or filled their share) count what they could claim now; the
//! rest of the limit is split by those counts and claimed, for at most
//! [`MAX_ROUNDS`] claim rounds. A claim without a priority filter, while
//! Flows of more than one priority are held across multiple shards, counts
//! first and each round goes to the shards whose Flows reach the highest
//! priority, for as many as they hold at it (audit gap G30); one that prefers
//! partitions or states counts first too ([`prefer`], ADR-050, ADR-066). A
//! blocking claim that found nothing parks in the waiter thread and starts a new attempt when woken.

use std::sync::{Arc, Weak};
use std::time::Instant;

use wf_application::commands::queue::{ClaimFlows, ClaimedFlow, Partition, Reply, ServiceError};

use crate::supervision::shard::Request;
use crate::supervision::shard::state::Peeked;
use crate::supervision::shard::state::credit::CreditPool;
use crate::supervision::waiters::{Parked, Wake, Woken};

use super::admission::Class;
use super::router::{Router, WakeMask, first_round_shares};

#[cfg(test)]
mod lost_tests;
mod packed;
mod phased;
#[cfg(test)]
mod phased_tests;
mod prefer;
mod round;
#[cfg(test)]
mod round_tests;
mod single;
#[cfg(test)]
mod single_tests;

pub(crate) use packed::{
    ClaimPlan, continue_packed_short, start_packed, start_packed_routed, start_packed_with_credits,
};
use prefer::start_windows;
use round::{
    Gather, ShardSet, answer, arrive, claimable, gather, next_shares, pass_on, soonest, to_ask,
};
pub(crate) use round::{blocking_from_ms, named, packed_named};

pub(crate) fn phased_applies(router: &Router, request: &ClaimFlows) -> bool {
    phased::applies(router, request)
}

/// Most claim rounds in one attempt.
const MAX_ROUNDS: u8 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Blocking {
    No,
    Until(Instant),
    Forever,
}

struct ClaimRun {
    router: Weak<Router>,
    request: Arc<ClaimFlows>,
    partitions: Option<Arc<[Partition]>>,
    blocking: Blocking,
    reply: Reply<Vec<ClaimedFlow>>,
    claimed: Vec<ClaimedFlow>,
    failure: Option<ServiceError>,
    /// Whether a round may have claimed Flows it could not name.
    unknown: bool,
    epoch: u64,
    rounds: u8,
    /// Shards known to have nothing more for this attempt.
    exhausted: ShardSet,
    /// Shards that told when their next Flow falls due in this attempt.
    timed: ShardSet,
    /// When the next Flow the shards told of in this attempt falls due.
    due: Option<Instant>,
    /// A governed claim's credits (ADR-014 step 15).
    credits: Option<Arc<CreditPool>>,
    /// The arrival that woke it last.
    woken: Option<Woken>,
}

/// Starts a claim, stamping each Flow taken with one of `credits` when
/// governed; `reply` is called once.
pub(crate) fn start(
    router: &Arc<Router>,
    request: ClaimFlows,
    credits: Option<Arc<CreditPool>>,
    reply: Reply<Vec<ClaimedFlow>>,
) {
    if phased::applies(router, &request) {
        return phased::claim(router, request, credits, reply);
    }
    let partitions: Option<Arc<[Partition]>> = request
        .partitions
        .as_ref()
        .map(|names| names.iter().map(|name| Partition::parse(name)).collect());
    if request.limit > 0
        && let Some(shard) = router.single_owner_shard(&request, partitions.as_deref())
    {
        return single::start_single_shard(router, request, partitions, credits, shard, reply);
    }
    if request.block_ms.is_none() && !router.has_holder_shard(&request, partitions.as_deref()) {
        return reply(Ok(Vec::new()));
    }
    let holders = router.holders(&request, partitions.as_deref());
    let shards = holders.iter().map(|(index, _)| *index);
    if let Err(error) = router.admit(shards, Class::Other) {
        return reply(Err(error));
    }
    let blocking = blocking_from_ms(request.block_ms);
    let run = Box::new(ClaimRun {
        router: Arc::downgrade(router),
        request: Arc::new(request),
        partitions,
        blocking,
        reply,
        claimed: Vec::new(),
        failure: None,
        unknown: false,
        epoch: 0,
        rounds: 0,
        exhausted: ShardSet::default(),
        timed: ShardSet::default(),
        due: None,
        credits,
        woken: None,
    });
    attempt(router, run, Some(holders));
}

fn attempt(router: &Router, mut run: Box<ClaimRun>, initial: Option<Vec<(usize, u64)>>) {
    if run.blocking != Blocking::No {
        run.epoch = router.waiters.epoch_for(&run.request.flow_type);
    }
    run.rounds = 0;
    run.due = None;
    run.exhausted = ShardSet::none_of(router.shards.len());
    run.timed = ShardSet::none_of(router.shards.len());
    start_windows(&mut run.request, None);
    let holders =
        initial.unwrap_or_else(|| router.holders(&run.request, run.partitions.as_deref()));
    if holders.is_empty() {
        return settle(router, run);
    }
    if router.peeks_first(&run.request, holders.len()) {
        return peek(router, run);
    }
    let holders = router.due_first(&run.request, run.partitions.is_some(), holders);
    let turn = router.next_claim_turn();
    let shares = first_round_shares(
        run.request.limit,
        &holders,
        turn,
        (run.partitions.is_some(), run.request.any_partition),
        None,
    );
    claim_round(router, run, shares);
}

fn claim_round(router: &Router, run: Box<ClaimRun>, shares: Vec<(usize, usize)>) {
    let request = Arc::clone(&run.request);
    let partitions = run.partitions.clone();
    let credits = run.credits.clone();
    if shares.len() == 1
        && let Some(&(index, limit)) = shares.first()
    {
        router.send(
            index,
            Request::Claim {
                request,
                limit,
                partitions,
                credits,
                done: Box::new(move |result| {
                    let mut run = run;
                    merge_part(&mut run, index, limit, result);
                    after_claim_round(run);
                }),
            },
        );
        return;
    }
    let round: Gather<ClaimRun, Result<Vec<ClaimedFlow>, ServiceError>> = gather(run, shares.len());
    let mut wakes = WakeMask::default();
    for (index, limit) in shares {
        let part = Arc::clone(&round);
        router.send_deferred(
            index,
            Request::Claim {
                request: Arc::clone(&request),
                limit,
                partitions: partitions.clone(),
                credits: credits.clone(),
                done: Box::new(move |result| {
                    if let Some((run, parts)) = arrive(&part, (index, limit, result)) {
                        claimed(run, parts);
                    }
                }),
            },
            &mut wakes,
        );
    }
    router.flush_wakes(&mut wakes);
}

fn merge_part(
    run: &mut ClaimRun,
    index: usize,
    share: usize,
    result: Result<Vec<ClaimedFlow>, ServiceError>,
) {
    let short = match result {
        Ok(flows) => {
            let short = flows.len() < share;
            run.claimed.extend(flows);
            short
        }
        Err(error) => {
            run.unknown |= error == ServiceError::Unavailable;
            run.failure = Some(error);
            true
        }
    };
    if short {
        run.exhausted.mark(index);
    }
}

fn after_claim_round(mut run: Box<ClaimRun>) {
    run.rounds = run.rounds.saturating_add(1);
    // An unknown round settles the answer: more rounds would lease Flows
    // only for them to wait out their leases unseen.
    if run.unknown || run.claimed.len() >= run.request.limit {
        return finish(*run);
    }
    match run.router.upgrade() {
        Some(router) => peek(&router, run),
        None => fail(*run, ServiceError::Unavailable),
    }
}

fn claimed(
    mut run: Box<ClaimRun>,
    parts: Vec<(usize, usize, Result<Vec<ClaimedFlow>, ServiceError>)>,
) {
    for (index, share, result) in parts {
        merge_part(&mut run, index, share, result);
    }
    after_claim_round(run);
}

/// Asks shards what they could claim now, by [`to_ask`].
fn peek(router: &Router, run: Box<ClaimRun>) {
    let candidates = to_ask(
        router.holders(&run.request, run.partitions.as_deref()),
        (&run.exhausted, &run.timed),
        run.blocking != Blocking::No && run.claimed.is_empty(),
    );
    if candidates.is_empty() {
        return settle(router, run);
    }
    let remaining = run.request.limit.saturating_sub(run.claimed.len());
    let request = Arc::clone(&run.request);
    let partitions = run.partitions.clone();
    if candidates.len() == 1
        && let Some(&index) = candidates.first()
    {
        router.send(
            index,
            Request::Peek {
                request,
                limit: remaining,
                partitions,
                done: Box::new(move |peeked| {
                    peeked_round(run, &[(index, 0, peeked)]);
                }),
            },
        );
        return;
    }
    let round: Gather<ClaimRun, Peeked> = gather(run, candidates.len());
    let mut wakes = WakeMask::default();
    for index in candidates {
        let part = Arc::clone(&round);
        router.send_deferred(
            index,
            Request::Peek {
                request: Arc::clone(&request),
                limit: remaining,
                partitions: partitions.clone(),
                done: Box::new(move |peeked| {
                    if let Some((run, parts)) = arrive(&part, (index, 0, peeked)) {
                        peeked_round(run, &parts);
                    }
                }),
            },
            &mut wakes,
        );
    }
    router.flush_wakes(&mut wakes);
}

fn peeked_round(mut run: Box<ClaimRun>, parts: &[(usize, usize, Peeked)]) {
    run.due = soonest(run.due, parts, Instant::now());
    for (index, _, peeked) in parts {
        run.timed.mark(*index);
        if peeked.available == 0 {
            run.exhausted.mark(*index);
        }
    }
    let counts = claimable(&run.request, parts);
    let Some(router) = run.router.upgrade() else {
        return fail(*run, ServiceError::Unavailable);
    };
    if counts.is_empty() {
        return settle(&router, run);
    }
    if run.rounds >= MAX_ROUNDS {
        // Flows are claimable but other claims keep taking them first.
        run.due = Some(Instant::now());
        return settle(&router, run);
    }
    let remaining = run.request.limit.saturating_sub(run.claimed.len());
    let turn = router.next_claim_turn();
    let shares = next_shares(&mut run.request, remaining, &counts, parts, turn);
    claim_round(&router, run, shares);
}

/// Replies, or parks a blocking claim that found nothing.
fn settle(router: &Router, mut run: Box<ClaimRun>) {
    if !run.claimed.is_empty() || run.failure.is_some() {
        return finish(*run);
    }
    let deadline = match run.blocking {
        Blocking::No => return finish(*run),
        Blocking::Until(deadline) if deadline <= Instant::now() => return finish(*run),
        Blocking::Until(deadline) => Some(deadline),
        Blocking::Forever => None,
    };
    let (due, woken) = (run.due, run.woken.take());
    let parked = Parked::for_claim(
        &Arc::clone(&run.request),
        run.partitions.clone(),
        run.epoch,
        (deadline, due, woken),
        Box::new(move |wake| resumed(run, wake)),
    );
    router.waiters.park(parked);
}

fn retry(mut run: Box<ClaimRun>, woken: Option<Woken>) {
    run.woken = woken;
    match run.router.upgrade() {
        Some(router) => attempt(&router, run, None),
        None => fail(*run, ServiceError::Unavailable),
    }
}

fn resumed(run: Box<ClaimRun>, wake: Wake) {
    match wake {
        Wake::Retry => retry(run, None),
        Wake::Arrived(woken) => retry(run, Some(woken)),
        Wake::Expired | Wake::Cancelled => finish(*run),
        Wake::Stopped => fail(*run, ServiceError::Unavailable),
        Wake::Full => fail(*run, ServiceError::TooManyWaiting),
    }
}

fn fail(mut run: ClaimRun, error: ServiceError) {
    run.failure = Some(error);
    finish(run);
}

/// Replies once the rounds are over, as [`answer`] says.
fn finish(run: ClaimRun) {
    let taken = !run.claimed.is_empty();
    let failed = run.failure.is_some() && !taken;
    pass_on(&run.router, run.woken.as_ref(), failed, named(&run.claimed));
    (run.reply)(answer(run.claimed, taken, run.failure, run.unknown));
}
