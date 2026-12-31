//! The shard thread's event loop, summary publication, and waiter wakeup.

mod summary;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{SystemTime, UNIX_EPOCH};

use wf_application::commands::flow::effect::Credit;
use wf_application::commands::queue::ServiceError;

use super::super::completer::Finish;
use super::super::waiters::{ArrivalCoalescer, arrival_buckets, arrivals_into};
use super::command::RoundLog;
use super::handle::handle;
use super::inbox::{RecvOutcome, ShardInbox};
use super::sink::Pending;
use super::state::{self, ShardState};
use super::{Links, Releases, Request, Wakes};

use summary::Published;
pub(crate) use summary::{ShardSummary, TYPE_BUCKETS, TypeMask};

/// Most requests one shard applies before appending.
const MAX_REQUESTS_PER_ROUND: usize = 256;
/// Most terminal records one round removes.
const MAX_REMOVALS_PER_ROUND: usize = 4_096;
/// Upper bound on upfront framed WAL pre-reservation for one round (1 MiB).
const MAX_PREALLOC_RAW_BYTES: usize = 1_048_576;

fn estimate_raw_bytes(round: &[Request], state: &ShardState) -> usize {
    let mut available_ready = usize::try_from(state.ready()).unwrap_or(usize::MAX);
    let available_leased = usize::try_from(state.leased()).unwrap_or(usize::MAX);
    round.iter().fold(0_usize, |total, request| {
        total.saturating_add(request.estimated_raw_bytes(&mut available_ready, available_leased))
    })
}

/// Committed time: the wall clock, never earlier than the previous round.
fn committed_now(previous: u64) -> u64 {
    let wall = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| u64::try_from(elapsed.as_millis()).ok())
        .unwrap_or(previous);
    wall.max(previous)
}

/// Releases `credits` once the round that freed them is durable.
fn release_once_durable(release: Releases, credits: Vec<Credit>) -> Finish {
    Finish::boxed(move |durable: Result<(), ServiceError>| {
        if durable.is_ok() {
            release(credits);
        }
    })
}

fn wake_once_durable(wake: Wakes, wakes: Vec<state::schedule::Wake>) -> Finish {
    Finish::boxed(move |durable: Result<(), ServiceError>| {
        if durable.is_ok() {
            wake(wakes);
        }
    })
}

/// Keeps a reused round buffer bounded after occasional traffic spikes.
fn reset_buf<T>(buf: &mut Vec<T>) {
    buf.clear();
    if buf.capacity() > 4096 {
        buf.shrink_to(256);
    }
}

fn release_round(
    links: &Links,
    log: RoundLog,
    (sequence, proposed_seq, failed): (&mut u64, &mut u64, &mut bool),
    finishes: Vec<Finish>,
) {
    let bytes = log.bytes();
    let pending = if *failed {
        None
    } else {
        links.pressure.log().give(bytes);
        let taken = links.sink.take_round(log, *sequence);
        if taken.is_none() {
            let shard = links.index;
            tracing::error!(
                "shard {shard} answers no more: its log did not take {bytes} bytes of changes"
            );
        }
        taken
    };
    match &pending {
        Some(Pending::Appended {
            sequence: covered, ..
        }) => *sequence = *covered,
        Some(Pending::Prepared(Some(_)) | Pending::Parts(_)) => {
            *proposed_seq = proposed_seq.saturating_add(1);
        }
        Some(Pending::Proposed(body)) if !body.is_empty() => {
            *proposed_seq = proposed_seq.saturating_add(1);
        }
        Some(Pending::Proposed(_) | Pending::Prepared(None)) => {}
        None => *failed = true,
    }
    match pending {
        Some(pending) if !*failed => {
            links
                .sink
                .release(links.index, *proposed_seq, pending, finishes);
        }
        _ => {
            for finish in finishes {
                finish.call(Err(ServiceError::Unavailable));
            }
        }
    }
}

fn notify_waiters(links: &Links, state: &mut ShardState, log: &RoundLog) {
    let freed = state.take_freed();
    let freed_buckets = state.take_freed_buckets();
    if freed.is_empty() && freed_buckets.is_empty() && !log.has_create() {
        return;
    }
    let mut touched = arrival_buckets(log, &freed);
    touched.merge(freed_buckets);
    links
        .waiters
        .arrived_buckets_on(usize::from(links.index), touched, |parked| {
            let mut out = ArrivalCoalescer::default();
            arrivals_into(log, freed, parked, &mut out);
            state.drain_freed_entries(parked, &mut out);
            out.into_vec()
        });
    state.clear_freed_entries();
}

/// What a shard does when a round brings nothing: settles its cold work,
/// steps the attribute-index rebuild and, once no cold work is pending, lets
/// [`ShardState::upkeep`] give memory back. Only here, never after a round
/// with requests, so the pause an upkeep can take never stands in front of a
/// queued request and the busy path pays nothing for it.
pub(super) fn idle(state: &mut ShardState, now: u64) {
    if state.needs_cool() {
        state.cool();
    }
    if state.needs_attr_rebuild() {
        state.step_attr_rebuild();
    }
    state.release_stale_cold_files();
    if !state.needs_cool() {
        state.upkeep(now);
    }
}

/// Settles a cold-writer completion wakeup without invoking idle compaction.
pub(super) fn settle_cold_wake(state: &mut ShardState) {
    if state.needs_cool() {
        state.cool();
    }
    if state.needs_attr_rebuild() {
        state.step_attr_rebuild();
    }
    state.release_stale_cold_files();
}

/// Publishes what a round counted, if this member decided it (ADR-051): what
/// a follower applied, and what was not logged, is not counted.
fn count(links: &Links, state: &mut ShardState, decided: bool) {
    if decided {
        links.counted.take(&mut state.tally);
    } else {
        state.tally.clear();
    }
}

/// What a round leaves to do while its log is synced.
fn tidy(state: &mut ShardState) {
    // Cool finished/warmed Flows in overlap with log sync / Raft commit (ADR-016).
    if state.needs_cool() {
        state.cool();
    }
    // Step bounded AttrIndex rebuild for restored cold stubs.
    if state.needs_attr_rebuild() {
        state.step_attr_rebuild();
    }
    // One atomic load so busy hot-only shards never pin deleted cold files.
    state.release_stale_cold_files();
}

/// Takes the next requests, without waiting for one while `busy`.
fn receive(inbox: &ShardInbox, round: &mut Vec<Request>, busy: bool) -> Option<RecvOutcome> {
    if busy {
        inbox.try_recv_round(round, MAX_REQUESTS_PER_ROUND)
    } else {
        Some(inbox.recv_round(round, MAX_REQUESTS_PER_ROUND))
    }
}

/// Counts the requests in `round` out of the shard's backlog.
fn took(links: &Links, round: &[Request]) {
    let taken = round.iter().fold(0_usize, |total, request| {
        total.saturating_add(request.weight())
    });
    if taken > 0 {
        links.summary.backlog.fetch_sub(taken, Ordering::Relaxed);
    }
}

/// What a round's requests left to do.
struct Applied {
    /// To finish once the round's changes are durable.
    durable: Vec<Finish>,
    /// To finish once what the round did is published: claims that took
    /// nothing and changed nothing, which promise nothing (ADR-065).
    at_once: Vec<Finish>,
    /// Whether all it took only read.
    reads: bool,
}

/// Applies `requests` until their changes fill the round (ADR-055); at least
/// one, so that a shard whose sweeps fill its rounds still answers. One whose
/// log failed applies none: it has to refuse them all, and what they bring
/// would stay in its memory. It takes none that changes something either while
/// the log would take the next snapshot's room on the disk (ADR-057).
fn apply_round(
    state: &mut ShardState,
    links: &Links,
    (now, serving, failed): (u64, bool, bool),
    requests: &mut std::vec::Drain<'_, Request>,
    log: &mut RoundLog,
) -> Applied {
    let mut applied = Applied {
        durable: Vec::with_capacity(requests.len()),
        at_once: Vec::new(),
        reads: true,
    };
    let room = links.pressure.log().left();
    for request in requests {
        applied.reads &= request.reads_only();
        if !serving && !request.internal() && !request.reads_only() {
            request.fail(ServiceError::Reroute);
            continue;
        }
        let broken_off = state.broken_off() && !matches!(request, Request::Install { .. });
        if broken_off || (failed && !request.internal()) {
            request.fail(ServiceError::Unavailable);
            continue;
        }
        if log.bytes() >= room && request.changes() {
            request.fail(ServiceError::Busy);
            continue;
        }
        let at = (links.index, now);
        let before = log.changes();
        if let Some(finish) = handle(state, at, request, (&mut *log, &links.renew)) {
            // One that took nothing may have failed Flows that ran out of time.
            if finish.took_none() && log.changes() == before {
                applied.at_once.push(finish);
            } else {
                applied.durable.push(finish);
            }
        }
        if log.bytes() >= links.round_bytes {
            break;
        }
    }
    applied
}

/// The shard thread's loop; returns when the router drops its sender.
pub(crate) fn run(mut state: ShardState, inbox: &Arc<ShardInbox>, links: &Links) {
    inbox.bind_current_thread();
    state.bind_cold_wake(Arc::clone(inbox));
    // The log's changes, applied again as the node opened, were counted then.
    state.tally.clear();
    let mut now = 0;
    let mut sequence = 0;
    let mut proposed_seq = 0_u64;
    let mut failed = false;
    let mut published = Published::from_state(&state);
    let mut round: Vec<Request> = Vec::with_capacity(MAX_REQUESTS_PER_ROUND);
    // Requests taken that the last round had no more room for (ADR-055).
    let mut rest: Vec<Request> = Vec::new();
    let mut log = RoundLog::default();
    loop {
        reset_buf(&mut round);
        links.sink.wait_for_room();
        let outcome = if rest.is_empty() {
            let outcome = receive(inbox, &mut round, state.needs_attr_rebuild());
            if outcome == Some(RecvOutcome::Disconnected) {
                break;
            }
            took(links, &round);
            outcome
        } else {
            std::mem::swap(&mut round, &mut rest);
            Some(RecvOutcome::Requests)
        };
        now = committed_now(now);
        let serving = links.role.serves();
        log.reset();
        log.set_group_prefix(links.sink.proposal_prefix());
        if !failed && serving && !state.on_hold() {
            log.extend(state.sweep_timeouts(now, MAX_REMOVALS_PER_ROUND));
            log.extend(state.sweep(now, MAX_REMOVALS_PER_ROUND));
            state.forget_unused_preferred(now);
            if state.note_lost(now) {
                notify_waiters(links, &mut state, &RoundLog::default());
            }
        }
        if round.is_empty() && log.is_empty() && !state.has_credit_releases() {
            if outcome == Some(RecvOutcome::ColdWake) {
                settle_cold_wake(&mut state);
            } else {
                idle(&mut state, now);
            }
            continue;
        }
        let mut all_reads_only = log.is_empty();
        if !failed && serving {
            let raw_estimate = estimate_raw_bytes(&round, &state);
            if raw_estimate > 0 {
                log.reserve_raw(raw_estimate.min(MAX_PREALLOC_RAW_BYTES));
            }
        }
        let mut requests = round.drain(..);
        let Applied {
            durable: mut finishes,
            at_once,
            reads,
        } = apply_round(
            &mut state,
            links,
            (now, serving, failed),
            &mut requests,
            &mut log,
        );
        all_reads_only &= reads;
        rest.extend(requests);
        if !all_reads_only {
            log.extend(state.settle_children(now));
        }
        // Once all that the round's changes hold on to is known.
        state.free_old_values((serving && !failed).then_some(&mut log));
        // Release credits before round replies so follow-up claims see them (ADR-036).
        let credits = state.take_credit_releases();
        if !credits.is_empty() && serving {
            finishes.insert(0, release_once_durable(Arc::clone(&links.release), credits));
        }
        let wakes = state.take_schedule_wakes();
        if !wakes.is_empty() && serving {
            finishes.push(wake_once_durable(Arc::clone(&links.wake), wakes));
        }
        if !all_reads_only {
            published.sync(&links.summary, &state);
        }
        if let Some(level) = state.take_level_note() {
            log.put_first(level);
        }
        notify_waiters(links, &mut state, &log);
        links.sink.finish_now(at_once);
        let round_log = std::mem::take(&mut log);
        release_round(
            links,
            round_log,
            (&mut sequence, &mut proposed_seq, &mut failed),
            finishes,
        );
        count(links, &mut state, serving && !failed);
        tidy(&mut state);
    }
}
