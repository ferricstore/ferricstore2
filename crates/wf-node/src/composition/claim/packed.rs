//! Packed zero-per-item-allocation claim coordinator (ADR-013): mirrors
//! [`super`] while keeping shard replies inside [`PackedClaimedFlows`] slabs
//! so `wf-completer` and `wf-api-tcp` drop one buffer instead of `4 * N`
//! per-Flow `Vec<u8>`s across threads.

mod entry;

pub(crate) use entry::{
    ClaimPlan, continue_packed_short, start_packed, start_packed_routed, start_packed_with_credits,
};

use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use wf_application::commands::queue::{
    ClaimFlows, PackedClaimedFlows, Partition, Reply, ServiceError,
};

use crate::supervision::shard::Request;
use crate::supervision::shard::state::Peeked;
use crate::supervision::shard::state::credit::CreditPool;
use crate::supervision::waiters::{Arrival, Parked, Wake};

use super::super::router::{Router, WakeMask, first_round_shares, peek_shares};
use super::round::{Exhausted, Gather, answer, arrive, claimable, gather};
use super::{Blocking, MAX_ROUNDS, packed_named, pass_on, prefers_due};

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
    exhausted: Exhausted,
    timed: bool,
    wait_ms: Option<u64>,
    /// The arrival that woke it last.
    woken: Option<Arc<Arrival>>,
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
    run.timed = false;
    run.wait_ms = None;
    run.exhausted.reset(router.shards.len());
    let holders =
        initial.unwrap_or_else(|| router.holders(&run.request, run.partitions.as_deref()));
    if holders.is_empty() {
        return settle(router, run);
    }
    if holders.len() > 1
        && run.request.priority.is_none()
        && prefers_due(&run.request)
        && router.mixed_priorities_for(&run.request.flow_type)
    {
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
    let holders: Vec<usize> = router
        .holders(&run.request, run.partitions.as_deref())
        .into_iter()
        .map(|(index, _)| index)
        .collect();
    let mut candidates: Vec<usize> = holders
        .iter()
        .copied()
        .filter(|i| !run.exhausted.is_exhausted(*i))
        .collect();
    if candidates.is_empty() && run.blocking != Blocking::No && run.claimed.is_empty() && !run.timed
    {
        candidates = holders;
    }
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
    run.timed = true;
    run.wait_ms = parts.iter().filter_map(|(_, _, p)| p.wait_ms).min();
    for (index, _, peeked) in parts {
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
        run.wait_ms = Some(0);
        return settle(&router, run);
    }
    let remaining = run.request.limit.saturating_sub(run.claimed.len());
    let turn = router.next_claim_turn();
    claim_round(&router, run, peek_shares(remaining, &counts, turn), None);
}

fn settle(router: &Router, run: Box<PackedRun>) {
    if !run.claimed.is_empty() || run.failure.is_some() {
        return finish(*run);
    }
    let deadline = match run.blocking {
        Blocking::No => return finish(*run),
        Blocking::Until(deadline) if deadline <= Instant::now() => return finish(*run),
        Blocking::Until(deadline) => Some(deadline),
        Blocking::Forever => None,
    };
    let due = run
        .wait_ms
        .and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)));
    let parked = Parked::for_claim(
        &Arc::clone(&run.request),
        run.partitions.clone(),
        run.epoch,
        (deadline, due),
        Box::new(move |wake| resumed(run, wake)),
    );
    router.waiters.park(parked);
}

fn retry(mut run: Box<PackedRun>, woken: Option<Arc<Arrival>>) {
    run.woken = woken;
    match run.router.upgrade() {
        Some(router) => attempt(&router, run, None, None, None),
        None => fail(*run, ServiceError::Unavailable),
    }
}

fn resumed(run: Box<PackedRun>, wake: Wake) {
    match wake {
        Wake::Retry => retry(run, None),
        Wake::Arrived(arrival) => retry(run, Some(arrival)),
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
    pass_on(
        &run.router,
        run.woken.as_deref(),
        packed_named(&run.claimed),
    );
    (run.reply)(answer(run.claimed, taken, run.failure, run.unknown));
}
