//! The shard thread's event loop, summary publication, and waiter wakeup.

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use wf_application::commands::flow::effect::Credit;
use wf_application::commands::queue::ServiceError;

use super::super::completer::Finish;
use super::super::waiters::{ArrivalCoalescer, Waiters, arrival_buckets, arrivals_into};
use super::command::RoundLog;
use super::handle::handle;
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

/// Zero-sized 64-byte alignment barrier separating shard-published summary
/// fields from producer-mutated `backlog` across cache lines.
#[repr(align(64))]
struct CachePad;

/// Cache-line-aligned per-shard atomic counters: shard-written summary fields
/// sit on cache line 0; Tokio-mutated `backlog` sits behind `CachePad`.
#[repr(C, align(64))]
pub(crate) struct ShardSummary {
    /// Due-indexed Flows, published after each round.
    pub(crate) ready: AtomicU64,
    /// Leased running Flows, published after each round.
    pub(crate) leased: AtomicU64,
    /// The earliest lease deadline, `u64::MAX` with none.
    pub(crate) expiry: AtomicU64,
    /// 64-bucket `flow_type` presence mask for due-indexed priority 0 Flows.
    pub(crate) ready_p0: AtomicU64,
    /// 64-bucket `flow_type` presence mask for due-indexed priority 1 Flows.
    pub(crate) ready_p1: AtomicU64,
    /// 64-bucket `flow_type` presence mask for due-indexed priority >= 2 Flows.
    pub(crate) ready_p2: AtomicU64,
    /// 64-bucket `flow_type` presence mask for leased running Flows.
    pub(crate) leased_buckets: AtomicU64,
    /// Bitmask of priorities 0..=2 with nonzero due-indexed Flows (audit G25).
    pub(crate) priority_mask: AtomicU8,
    _pad_backlog: CachePad,
    /// Items sent and not yet taken by the shard (ADR-017).
    pub(crate) backlog: AtomicUsize,
}

impl ShardSummary {
    pub(crate) fn new(
        ready: u64,
        leased: u64,
        expiry: u64,
        by_priority: [u64; 3],
        (ready_buckets, leased_buckets): ([u64; 3], u64),
    ) -> Self {
        let [p0, p1, p2] = ready_buckets;
        Self {
            ready: AtomicU64::new(ready),
            leased: AtomicU64::new(leased),
            expiry: AtomicU64::new(expiry),
            ready_p0: AtomicU64::new(p0),
            ready_p1: AtomicU64::new(p1),
            ready_p2: AtomicU64::new(p2),
            leased_buckets: AtomicU64::new(leased_buckets),
            priority_mask: AtomicU8::new(priority_mask_of(by_priority)),
            _pad_backlog: CachePad,
            backlog: AtomicUsize::new(0),
        }
    }

    /// Bucket index in `0..64` for `flow_type` in the per-type presence masks.
    #[inline]
    pub(crate) fn type_bucket(flow_type: &[u8]) -> usize {
        Waiters::bucket_for(flow_type) & 63
    }

    /// Single-bit mask in `0..64` for `flow_type` in the per-type presence masks.
    #[inline]
    pub(crate) fn type_bit(flow_type: &[u8]) -> u64 {
        let shift = u32::try_from(Self::type_bucket(flow_type)).unwrap_or(0);
        1_u64.wrapping_shl(shift)
    }

    /// Whether this shard's last round held a due-indexed Flow in `bit`'s
    /// bucket (scoped to `priority` when set).
    #[inline]
    pub(crate) fn has_ready_bucket(&self, bit: u64, priority: Option<u8>) -> bool {
        let mask = match priority {
            Some(0) => self.ready_p0.load(Ordering::Relaxed),
            Some(1) => self.ready_p1.load(Ordering::Relaxed),
            Some(_) => self.ready_p2.load(Ordering::Relaxed),
            None => {
                self.ready_p0.load(Ordering::Relaxed)
                    | self.ready_p1.load(Ordering::Relaxed)
                    | self.ready_p2.load(Ordering::Relaxed)
            }
        };
        (mask & bit) != 0
    }

    /// Whether this shard's last round held a leased running Flow in `bit`'s
    /// bucket.
    #[inline]
    pub(crate) fn has_leased_bucket(&self, bit: u64) -> bool {
        (self.leased_buckets.load(Ordering::Relaxed) & bit) != 0
    }

    /// 3-bit priority mask (`bit p` for priority `p`) of due-indexed Flows in
    /// `bit`'s bucket as of this shard's last round.
    #[inline]
    pub(crate) fn ready_priority_mask_for(&self, bit: u64) -> u8 {
        let b0 = u8::from((self.ready_p0.load(Ordering::Relaxed) & bit) != 0);
        let b1 = u8::from((self.ready_p1.load(Ordering::Relaxed) & bit) != 0).wrapping_shl(1);
        let b2 = u8::from((self.ready_p2.load(Ordering::Relaxed) & bit) != 0).wrapping_shl(2);
        b0 | b1 | b2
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
    ready_buckets: [u64; 3],
    leased_buckets: u64,
    mask: u8,
}

impl Published {
    fn from_state(state: &ShardState) -> Self {
        let (ready_buckets, leased_buckets) = state.type_bucket_masks();
        Self {
            ready: state.ready(),
            leased: state.leased(),
            expiry: state.earliest_lease(),
            ready_buckets,
            leased_buckets,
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
        let ([p0, p1, p2], leased_buckets) = state.type_bucket_masks();
        let [cur0, cur1, cur2] = &mut self.ready_buckets;
        if p0 != *cur0 {
            *cur0 = p0;
            summary.ready_p0.store(p0, Ordering::Relaxed);
        }
        if p1 != *cur1 {
            *cur1 = p1;
            summary.ready_p1.store(p1, Ordering::Relaxed);
        }
        if p2 != *cur2 {
            *cur2 = p2;
            summary.ready_p2.store(p2, Ordering::Relaxed);
        }
        if leased_buckets != self.leased_buckets {
            self.leased_buckets = leased_buckets;
            summary
                .leased_buckets
                .store(leased_buckets, Ordering::Relaxed);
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

fn notify_waiters(links: &Links, state: &mut ShardState, log: &RoundLog) {
    let freed = state.take_freed();
    let freed_buckets = state.take_freed_buckets();
    if freed.is_empty() && freed_buckets.is_empty() && !log.has_create() {
        return;
    }
    let mut touched = arrival_buckets(log, &freed);
    touched.merge(freed_buckets);
    links.waiters.arrived_buckets(touched, |parked| {
        let mut out = ArrivalCoalescer::default();
        arrivals_into(log, freed, parked, &mut out);
        state.drain_freed_entries(parked, &mut out);
        out.into_vec()
    });
    state.clear_freed_entries();
}

/// The shard thread's loop; returns when the router drops its sender.
pub(crate) fn run(mut state: ShardState, inbox: &Arc<ShardInbox>, links: &Links) {
    inbox.bind_current_thread();
    state.bind_cold_wake(Arc::clone(inbox));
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
        notify_waiters(links, &mut state, &log);
        let round_log = std::mem::take(&mut log);
        release_round(
            links,
            round_log,
            (&mut sequence, &mut proposed_seq, &mut failed),
            finishes,
        );
        // Cool finished/warmed Flows in overlap with log sync / Raft commit (ADR-016).
        if state.needs_cool() {
            state.cool();
        }
        // Step bounded AttrIndex rebuild for restored cold stubs.
        if state.needs_attr_rebuild() {
            state.step_attr_rebuild();
        }
    }
}
