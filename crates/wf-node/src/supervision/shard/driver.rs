//! The shard thread's event loop, summary publication, and waiter wakeup.

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use wf_application::commands::flow::effect::Credit;
use wf_application::commands::queue::ServiceError;

use super::super::completer::Finish;
use super::super::waiters::Arrival;
use super::command::{self, Logged, RoundLog};
use super::handle::handle;
use super::image;
use super::inbox::{RecvOutcome, ShardInbox};
use super::sink::Pending;
use super::state::{self, ShardState};
use super::{Links, Releases, Request, Wakes};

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

/// Cache-line-aligned per-shard atomic counters published after each round
/// and read by routing/claim/admission paths without false sharing.
#[repr(align(64))]
pub(crate) struct ShardSummary {
    /// Due-indexed Flows, published after each round.
    pub(crate) ready: AtomicU64,
    /// Leased running Flows, published after each round.
    pub(crate) leased: AtomicU64,
    /// The earliest lease deadline, `u64::MAX` with none.
    pub(crate) expiry: AtomicU64,
    /// Items sent and not yet taken by the shard (ADR-017).
    pub(crate) backlog: AtomicUsize,
    /// Bitmask of priorities 0..=2 with nonzero due-indexed Flows (audit G25).
    pub(crate) priority_mask: AtomicU8,
}

impl ShardSummary {
    pub(crate) fn new(ready: u64, leased: u64, expiry: u64, by_priority: [u64; 3]) -> Self {
        Self {
            ready: AtomicU64::new(ready),
            leased: AtomicU64::new(leased),
            expiry: AtomicU64::new(expiry),
            backlog: AtomicUsize::new(0),
            priority_mask: AtomicU8::new(priority_mask_of(by_priority)),
        }
    }
}

/// Bit `p` is set when `by_priority[p] > 0`.
pub(crate) const fn priority_mask_of(by_priority: [u64; 3]) -> u8 {
    let b0 = if by_priority[0] > 0 { 1_u8 } else { 0 };
    let b1 = if by_priority[1] > 0 { 2_u8 } else { 0 };
    let b2 = if by_priority[2] > 0 { 4_u8 } else { 0 };
    b0 | b1 | b2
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

fn push_unique_arrival(arrivals: &mut Vec<Arrival>, arrival: Arrival) {
    if !arrivals.contains(&arrival) {
        arrivals.push(arrival);
    }
}

/// The queues that gained Flows in a round, for parked claims.
fn arrivals(log: &RoundLog) -> Vec<Arrival> {
    let mut arrivals: Vec<Arrival> = Vec::new();
    for raw in log.raw_slices() {
        if let Some((flow_type, state, priority)) = command::raw_create_arrival(raw) {
            push_unique_arrival(
                &mut arrivals,
                Arrival {
                    flow_type,
                    state,
                    priority,
                },
            );
        }
    }
    for change in &log.other {
        let arrival = match change {
            Logged::Create {
                flow_type,
                state,
                priority,
                ..
            } => Arrival {
                flow_type: flow_type.clone(),
                state: state.clone(),
                priority: *priority,
            },
            Logged::Raw(bytes) => match command::raw_create_arrival(bytes) {
                Some((flow_type, state, priority)) => Arrival {
                    flow_type,
                    state,
                    priority,
                },
                None => continue,
            },
            // Only its type, state and priority matter (ADR-029).
            Logged::Put { image: bytes, .. } => match image::peek_arrival(bytes) {
                Some((flow_type, state, priority)) => Arrival {
                    flow_type,
                    state,
                    priority,
                },
                None => continue,
            },
            _ => continue,
        };
        push_unique_arrival(&mut arrivals, arrival);
    }
    arrivals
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

/// Cached shard summary values so atomics are written only when changed.
struct Published {
    ready: u64,
    leased: u64,
    expiry: u64,
    mask: u8,
}

impl Published {
    fn from_state(state: &ShardState) -> Self {
        Self {
            ready: state.ready(),
            leased: state.leased(),
            expiry: state.earliest_lease(),
            mask: priority_mask_of(state.ready_by_priority()),
        }
    }

    fn sync(&mut self, summary: &ShardSummary, state: &ShardState) {
        let ready = state.ready();
        if ready != self.ready {
            self.ready = ready;
            summary.ready.store(ready, Ordering::Relaxed);
        }
        let leased = state.leased();
        if leased != self.leased {
            self.leased = leased;
            summary.leased.store(leased, Ordering::Relaxed);
        }
        let expiry = state.earliest_lease();
        if expiry != self.expiry {
            self.expiry = expiry;
            summary.expiry.store(expiry, Ordering::Relaxed);
        }
        let mask = priority_mask_of(state.ready_by_priority());
        if mask != self.mask {
            self.mask = mask;
            summary.priority_mask.store(mask, Ordering::Relaxed);
        }
    }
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
    let pending = if *failed {
        None
    } else {
        links.sink.take_round(log, *sequence)
    };
    match &pending {
        Some(Pending::Appended {
            sequence: covered, ..
        }) => *sequence = *covered,
        Some(Pending::Prepared(Some(_))) => *proposed_seq = proposed_seq.saturating_add(1),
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

/// The shard thread's loop; returns when the router drops its sender.
pub(crate) fn run(mut state: ShardState, inbox: &ShardInbox, links: &Links) {
    inbox.bind_current_thread();
    let mut now = 0;
    let mut sequence = 0;
    let mut proposed_seq = 0_u64;
    let mut failed = false;
    let mut published = Published::from_state(&state);
    let mut round: Vec<Request> = Vec::with_capacity(MAX_REQUESTS_PER_ROUND);
    let mut log = RoundLog::default();
    loop {
        reset_buf(&mut round);
        let outcome = if state.needs_attr_rebuild() {
            inbox.try_recv_round(&mut round, MAX_REQUESTS_PER_ROUND)
        } else {
            Some(inbox.recv_round(&mut round, MAX_REQUESTS_PER_ROUND))
        };
        if outcome == Some(RecvOutcome::Disconnected) {
            break;
        }
        let taken = round.iter().fold(0_usize, |total, request| {
            total.saturating_add(request.weight())
        });
        if taken > 0 {
            links.summary.backlog.fetch_sub(taken, Ordering::Relaxed);
        }
        now = committed_now(now);
        let serving = links.role.serves();
        log.reset();
        if !failed && serving {
            log.extend(state.sweep_timeouts(now, MAX_REMOVALS_PER_ROUND));
            log.extend(state.sweep(now, MAX_REMOVALS_PER_ROUND));
        }
        if round.is_empty() && log.is_empty() && !state.has_credit_releases() {
            if state.needs_cool() {
                state.cool();
            }
            if state.needs_attr_rebuild() {
                state.step_attr_rebuild();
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
        let mut finishes: Vec<Finish> = Vec::with_capacity(round.len());
        for request in round.drain(..) {
            if !request.reads_only() {
                all_reads_only = false;
            }
            if !serving && !request.internal() && !request.reads_only() {
                request.fail(ServiceError::Reroute);
                continue;
            }
            if let Some(finish) = handle(
                &mut state,
                (links.index, now),
                request,
                (&mut log, &links.renew),
            ) {
                finishes.push(finish);
            }
        }
        if !all_reads_only {
            log.extend(state.settle_children(now));
        }
        // Credits go back before any reply of the round is sent, so a claim
        // the client sends after a reply finds them released (ADR-036).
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
        let freed = state.take_freed();
        if !freed.is_empty() || log.has_create() {
            links.waiters.arrived_on(usize::from(links.index), || {
                let mut arrived = arrivals(&log);
                arrived.extend(freed);
                arrived
            });
        }
        release_round(
            links,
            std::mem::take(&mut log),
            (&mut sequence, &mut proposed_seq, &mut failed),
            finishes,
        );
        // Flows loaded for the round go back to disk; Flows that finished
        // move there (ADR-016), overlapping with log sync / Raft commit.
        if state.needs_cool() {
            state.cool();
        }
        // Incremental AttrIndex rebuild for restored cold stubs, bounded to
        // one batch per round so live traffic is never stalled.
        if state.needs_attr_rebuild() {
            state.step_attr_rebuild();
        }
    }
}
