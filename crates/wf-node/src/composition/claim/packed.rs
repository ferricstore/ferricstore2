//! Packed zero-per-item-allocation claim coordinator (ADR-013): mirrors
//! [`super`] while keeping shard replies inside [`PackedClaimedFlows`] slabs
//! so `wf-completer` and `wf-api-tcp` drop one buffer instead of `4 * N`
//! per-Flow `Vec<u8>`s across threads.

use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use wf_application::commands::queue::{
    ClaimFlows, PackedClaimedFlows, Partition, Reply, ServiceError,
};

use crate::supervision::shard::Request;
use crate::supervision::shard::state::Peeked;
use crate::supervision::waiters::{Parked, Wake};

use super::super::admission::Class;
use super::super::router::{Router, split};
use super::{Blocking, MAX_ROUNDS, phased, prefers_due, top_counts};

struct PackedRun {
    router: Weak<Router>,
    request: Arc<ClaimFlows>,
    partitions: Option<Arc<[Partition]>>,
    blocking: Blocking,
    reply: Reply<PackedClaimedFlows>,
    claimed: PackedClaimedFlows,
    failure: Option<ServiceError>,
    epoch: u64,
    rounds: u8,
    exhausted: Vec<bool>,
    timed: bool,
    wait_ms: Option<u64>,
}

/// Starts an ungoverned packed claim without attached record terms.
pub(crate) fn start_packed(
    router: &Arc<Router>,
    request: ClaimFlows,
    reply: Reply<PackedClaimedFlows>,
) {
    if phased::applies(router, &request) {
        return super::start(
            router,
            request,
            None,
            Box::new(move |result| {
                reply(result.map(|flows| PackedClaimedFlows::from_unpacked(&flows)));
            }),
        );
    }
    let partitions: Option<Arc<[Partition]>> = request
        .partitions
        .as_ref()
        .map(|names| names.iter().map(|name| Partition::parse(name)).collect());
    let holders = router.holders(&request, partitions.as_deref());
    let shards = holders.iter().map(|(index, _)| *index);
    if let Err(error) = router.admit(shards, Class::Other) {
        return reply(Err(error));
    }
    let blocking = match request.block_ms {
        None => Blocking::No,
        Some(0) => Blocking::Forever,
        Some(ms) => Instant::now()
            .checked_add(Duration::from_millis(ms))
            .map_or(Blocking::Forever, Blocking::Until),
    };
    let run = Box::new(PackedRun {
        router: Arc::downgrade(router),
        request: Arc::new(request),
        partitions,
        blocking,
        reply,
        claimed: PackedClaimedFlows::new(),
        failure: None,
        epoch: 0,
        rounds: 0,
        exhausted: Vec::new(),
        timed: false,
        wait_ms: None,
    });
    attempt(router, run, Some(holders));
}

fn attempt(router: &Router, mut run: Box<PackedRun>, initial: Option<Vec<(usize, u64)>>) {
    if run.blocking != Blocking::No {
        run.epoch = router.waiters.epoch();
    }
    run.rounds = 0;
    run.timed = false;
    run.wait_ms = None;
    run.exhausted = vec![false; router.shards.len()];
    let holders =
        initial.unwrap_or_else(|| router.holders(&run.request, run.partitions.as_deref()));
    if holders.is_empty() {
        return settle(router, run);
    }
    if run.request.priority.is_none() && prefers_due(&run.request) && router.mixed_priorities() {
        return peek(router, run);
    }
    let holders = router.due_first(&run.request, run.partitions.is_some(), holders);
    let turn = router
        .claim_turn
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let shares = split(run.request.limit, &holders, turn);
    claim_round(router, run, shares);
}

type Part<T> = (usize, usize, T);

struct Round<T> {
    remaining: usize,
    parts: Vec<Part<T>>,
    run: Option<Box<PackedRun>>,
}

type Gather<T> = Arc<Mutex<Round<T>>>;

fn gather<T>(run: Box<PackedRun>, parts: usize) -> Gather<T> {
    Arc::new(Mutex::new(Round {
        remaining: parts,
        parts: Vec::with_capacity(parts),
        run: Some(run),
    }))
}

fn arrive<T>(round: &Gather<T>, part: Part<T>) -> Option<(Box<PackedRun>, Vec<Part<T>>)> {
    let mut round = round.lock().unwrap_or_else(PoisonError::into_inner);
    round.parts.push(part);
    round.remaining = round.remaining.saturating_sub(1);
    if round.remaining > 0 {
        return None;
    }
    let run = round.run.take()?;
    Some((run, std::mem::take(&mut round.parts)))
}

fn claim_round(router: &Router, run: Box<PackedRun>, shares: Vec<(usize, usize)>) {
    if shares.len() == 1
        && let Some(&(index, limit)) = shares.first()
    {
        let request = Arc::clone(&run.request);
        let partitions = run.partitions.clone();
        router.send(
            index,
            Request::ClaimPacked {
                request,
                limit,
                partitions,
                done: Box::new(move |result| claimed_one(run, index, limit, result)),
            },
        );
        return;
    }
    let request = Arc::clone(&run.request);
    let partitions = run.partitions.clone();
    let round: Gather<Result<PackedClaimedFlows, ServiceError>> = gather(run, shares.len());
    for (index, limit) in shares {
        let part = Arc::clone(&round);
        router.send(
            index,
            Request::ClaimPacked {
                request: Arc::clone(&request),
                limit,
                partitions: partitions.clone(),
                done: Box::new(move |result| {
                    if let Some((run, parts)) = arrive(&part, (index, limit, result)) {
                        claimed(run, parts);
                    }
                }),
            },
        );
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
            run.failure = Some(error);
            true
        }
    };
    if short && let Some(exhausted) = run.exhausted.get_mut(index) {
        *exhausted = true;
    }
}

fn after_claim_round(mut run: Box<PackedRun>) {
    run.rounds = run.rounds.saturating_add(1);
    if run.claimed.len() >= run.request.limit {
        return finish(*run);
    }
    match run.router.upgrade() {
        Some(router) => peek(&router, run),
        None => fail(*run, ServiceError::Unavailable),
    }
}

fn claimed_one(
    mut run: Box<PackedRun>,
    index: usize,
    share: usize,
    result: Result<PackedClaimedFlows, ServiceError>,
) {
    merge_part(&mut run, index, share, result);
    after_claim_round(run);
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

fn peek(router: &Router, run: Box<PackedRun>) {
    let holders: Vec<usize> = router
        .holders(&run.request, run.partitions.as_deref())
        .into_iter()
        .map(|(index, _)| index)
        .collect();
    let mut candidates: Vec<usize> = holders
        .iter()
        .copied()
        .filter(|index| run.exhausted.get(*index) == Some(&false))
        .collect();
    if candidates.is_empty() && run.blocking != Blocking::No && run.claimed.is_empty() && !run.timed
    {
        candidates = holders;
    }
    if candidates.is_empty() {
        return settle(router, run);
    }
    let remaining = run.request.limit.saturating_sub(run.claimed.len());
    let request = Arc::clone(&run.request);
    let partitions = run.partitions.clone();
    let round: Gather<Peeked> = gather(run, candidates.len());
    for index in candidates {
        let part = Arc::clone(&round);
        router.send(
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
        );
    }
}

fn peeked_round(mut run: Box<PackedRun>, parts: &[(usize, usize, Peeked)]) {
    run.timed = true;
    run.wait_ms = parts
        .iter()
        .filter_map(|(_, _, peeked)| peeked.wait_ms)
        .min();
    for (index, _, peeked) in parts {
        if peeked.available == 0
            && let Some(exhausted) = run.exhausted.get_mut(*index)
        {
            *exhausted = true;
        }
    }
    let top = prefers_due(&run.request)
        .then(|| top_counts(parts))
        .flatten();
    let counts: Vec<(usize, u64)> = top.unwrap_or_else(|| {
        parts
            .iter()
            .filter(|(_, _, peeked)| peeked.available > 0)
            .filter_map(|(index, _, peeked)| Some((*index, u64::try_from(peeked.available).ok()?)))
            .collect()
    });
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
    let turn = router
        .claim_turn
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let shares = split(remaining, &counts, turn)
        .into_iter()
        .map(|(index, share)| {
            let available = counts
                .iter()
                .find(|(counted, _)| *counted == index)
                .and_then(|(_, count)| usize::try_from(*count).ok())
                .unwrap_or(0);
            (index, share.min(available))
        })
        .filter(|(_, share)| *share > 0)
        .collect();
    claim_round(&router, run, shares);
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
    let parked = Parked {
        flow_type: run.request.flow_type.clone(),
        states: run.request.states.clone(),
        priority: run.request.priority,
        epoch: run.epoch,
        deadline,
        due,
        cancellation: run.request.cancellation.clone(),
        resume: Box::new(move |wake| resumed(run, wake)),
    };
    router.waiters.park(parked);
}

fn resumed(run: Box<PackedRun>, wake: Wake) {
    match wake {
        Wake::Retry => match run.router.upgrade() {
            Some(router) => attempt(&router, run, None),
            None => fail(*run, ServiceError::Unavailable),
        },
        Wake::Expired | Wake::Cancelled => finish(*run),
        Wake::Stopped => fail(*run, ServiceError::Unavailable),
        Wake::Full => fail(*run, ServiceError::TooManyWaiting),
    }
}

fn fail(mut run: PackedRun, error: ServiceError) {
    run.failure = Some(error);
    finish(run);
}

fn finish(run: PackedRun) {
    let PackedRun {
        reply,
        claimed,
        failure,
        ..
    } = run;
    match failure {
        Some(error) if claimed.is_empty() => reply(Err(error)),
        _ => reply(Ok(claimed)),
    }
}
