//! Packed zero-per-item-allocation claim coordinator (ADR-013): mirrors
//! [`super`] while keeping shard replies inside [`PackedClaimedFlows`] slabs
//! so `wf-completer` and `wf-api-tcp` drop one buffer instead of `4 * N`
//! per-Flow `Vec<u8>`s across threads.

mod entry;

pub(crate) use entry::{
    ClaimPlan, continue_packed_short, start_packed, start_packed_routed, start_packed_with_credits,
};

use std::sync::{Arc, Weak};
use std::time::Instant;

use wf_application::commands::queue::{
    ClaimFlows, PackedClaimedFlows, Partition, Reply, ServiceError,
};

use crate::supervision::shard::Request;
use crate::supervision::shard::state::Peeked;
use crate::supervision::shard::state::credit::CreditPool;
use crate::supervision::waiters::{Parked, Wake, Woken};

use super::super::router::{Router, WakeMask, first_round_shares};
use super::round::{
    Gather, ShardSet, answer, arrive, claimable, gather, next_shares, soonest, to_ask,
};
use super::{Blocking, MAX_ROUNDS, packed_named, pass_on, start_windows};

fn send_to(router: &Router, index: usize, request: Request, wakes: Option<&mut WakeMask>) {
    if let Some(wakes) = wakes {
        router.send_deferred(index, request, wakes);
    } else {
        router.send(index, request);
    }
}

struct PackedRun {
    router: Weak<Router>,
    request: Arc<ClaimFlows>,
    partitions: Option<Arc<[Partition]>>,
    credits: Option<Arc<CreditPool>>,
    blocking: Blocking,
    reply: Reply<PackedClaimedFlows>,
    claimed: PackedClaimedFlows,
    failure: Option<ServiceError>,
    /// Whether a round may have claimed Flows it could not name.
    unknown: bool,
    epoch: u64,
    rounds: u8,
    exhausted: ShardSet,
    timed: ShardSet,
    /// When the next Flow the shards told of in this attempt falls due.
    due: Option<Instant>,
    /// The arrival that woke it last.
    woken: Option<Woken>,
}

fn attempt(
    router: &Router,
    mut run: Box<PackedRun>,
    initial: Option<Vec<(usize, u64)>>,
    preferred: Option<usize>,
    wakes: Option<&mut WakeMask>,
) {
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
        return peek(router, run, wakes);
    }
    let holders = router.due_first(&run.request, run.partitions.is_some(), holders);
    let turn = router.next_claim_turn();
    let shares = first_round_shares(
        run.request.limit,
        &holders,
        turn,
        (run.partitions.is_some(), run.request.any_partition),
        preferred,
    );
    claim_round(router, run, shares, wakes);
}

fn claim_round(
    router: &Router,
    run: Box<PackedRun>,
    shares: Vec<(usize, usize)>,
    wakes: Option<&mut WakeMask>,
) {
    if shares.len() == 1
        && let Some(&(index, limit)) = shares.first()
    {
        let request = Arc::clone(&run.request);
        let partitions = run.partitions.clone();
        let credits = run.credits.clone();
        send_to(
            router,
            index,
            Request::ClaimPacked {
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
            wakes,
        );
        return;
    }
    let request = Arc::clone(&run.request);
    let partitions = run.partitions.clone();
    let credits = run.credits.clone();
    let round: Gather<PackedRun, Result<PackedClaimedFlows, ServiceError>> =
        gather(run, shares.len());
    let mut local_wakes = wakes.is_none().then(WakeMask::default);
    let target_wakes = wakes.or(local_wakes.as_mut());
    let mut target_wakes = target_wakes;
    for (index, limit) in shares {
        let part = Arc::clone(&round);
        send_to(
            router,
            index,
            Request::ClaimPacked {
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
            target_wakes.as_deref_mut(),
        );
    }
    if let Some(mut owned) = local_wakes {
        router.flush_wakes(&mut owned);
    }
}

fn merge_part(
    run: &mut PackedRun,
    index: usize,
    share: usize,
    result: Result<PackedClaimedFlows, ServiceError>,
) {
    let short = match result {
        Ok(flows) => {
            let short = flows.len() < share;
            if run.claimed.is_empty() {
                run.claimed = flows;
            } else {
                let _appended = run.claimed.append(&flows);
            }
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

fn after_claim_round(mut run: Box<PackedRun>) {
    run.rounds = run.rounds.saturating_add(1);
    // An unknown round settles the answer (as in `super`).
    if run.unknown || run.claimed.len() >= run.request.limit {
        return finish(*run);
    }
    match run.router.upgrade() {
        Some(router) => peek(&router, run, None),
        None => fail(*run, ServiceError::Unavailable),
    }
}

fn claimed(
    mut run: Box<PackedRun>,
    parts: Vec<(usize, usize, Result<PackedClaimedFlows, ServiceError>)>,
) {
    for (index, share, result) in parts {
        merge_part(&mut run, index, share, result);
    }
    after_claim_round(run);
}

fn peek(router: &Router, run: Box<PackedRun>, wakes: Option<&mut WakeMask>) {
    let candidates = to_ask(
        router.holders(&run.request, run.partitions.as_deref()),
        (&run.exhausted, &run.timed),
        run.blocking != Blocking::No && run.claimed.is_empty(),
    );
    if candidates.is_empty() {
        return settle(router, run);
    }
    let (remaining, request, partitions) = (
        run.request.limit.saturating_sub(run.claimed.len()),
        Arc::clone(&run.request),
        run.partitions.clone(),
    );
    if candidates.len() == 1
        && let Some(&index) = candidates.first()
    {
        let req = Request::Peek {
            request,
            limit: remaining,
            partitions,
            done: Box::new(move |peeked| {
                peeked_round(run, &[(index, 0, peeked)]);
            }),
        };
        send_to(router, index, req, wakes);
        return;
    }
    let round: Gather<PackedRun, Peeked> = gather(run, candidates.len());
    let mut local_wakes = wakes.is_none().then(WakeMask::default);
    let mut target_wakes = wakes.or(local_wakes.as_mut());
    for index in candidates {
        let part = Arc::clone(&round);
        let done = Box::new(move |peeked| {
            if let Some((run, parts)) = arrive(&part, (index, 0, peeked)) {
                peeked_round(run, &parts);
            }
        });
        let req = Request::Peek {
            request: Arc::clone(&request),
            limit: remaining,
            partitions: partitions.clone(),
            done,
        };
        send_to(router, index, req, target_wakes.as_deref_mut());
    }
    if let Some(mut owned) = local_wakes {
        router.flush_wakes(&mut owned);
    }
}

fn peeked_round(mut run: Box<PackedRun>, parts: &[(usize, usize, Peeked)]) {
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
        run.due = Some(Instant::now());
        return settle(&router, run);
    }
    let remaining = run.request.limit.saturating_sub(run.claimed.len());
    let turn = router.next_claim_turn();
    let shares = next_shares(&mut run.request, remaining, &counts, parts, turn);
    claim_round(&router, run, shares, None);
}

fn settle(router: &Router, mut run: Box<PackedRun>) {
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

fn retry(mut run: Box<PackedRun>, woken: Option<Woken>) {
    run.woken = woken;
    match run.router.upgrade() {
        Some(router) => attempt(&router, run, None, None, None),
        None => fail(*run, ServiceError::Unavailable),
    }
}

fn resumed(run: Box<PackedRun>, wake: Wake) {
    match wake {
        Wake::Retry => retry(run, None),
        Wake::Arrived(woken) => retry(run, Some(woken)),
        Wake::Expired | Wake::Cancelled => finish(*run),
        Wake::Stopped => fail(*run, ServiceError::Unavailable),
        Wake::Full => fail(*run, ServiceError::TooManyWaiting),
    }
}

fn fail(mut run: PackedRun, error: ServiceError) {
    run.failure = Some(error);
    finish(run);
}

/// Replies once the rounds are over, as [`answer`] says.
fn finish(run: PackedRun) {
    let taken = !run.claimed.is_empty();
    let failed = run.failure.is_some() && !taken;
    pass_on(
        &run.router,
        run.woken.as_ref(),
        failed,
        packed_named(&run.claimed),
    );
    (run.reply)(answer(run.claimed, taken, run.failure, run.unknown));
}
