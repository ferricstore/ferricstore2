//! Idle-waiting and first-byte read helpers for [`super::FrameBuf`]: one
//! timer for each connection, reused inside one flat `poll_fn`, so that an
//! active connection makes no `Box::pin` for a frame, stays off the timer
//! wheel's lock, and does not give back buffers and reserves it needs next.
//!
//! A connection that is not busy gives back what a request left as soon as
//! it has read all its client sent, with no timer: one cost a request about
//! 3 µs (ADR-039). A busy one ([`BUSY_AFTER`]) keeps what it uses between
//! requests. Its timer, for what a burst grew and for reserves taken from
//! the node's limits, fires about four times a second
//! ([`BUSY_TIMER_DELAYS`]); the rest goes at its next wake.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::watch;
use tokio::time::{Instant as TokioInstant, Sleep};

use super::super::super::budget::ConnBudget;
use super::super::SESSION_CHECK;
use super::IDLE_READ_BUF_BYTES;

/// Requests no further apart than this are close together: what makes a
/// connection busy ([`BUSY_AFTER`]) and how long a busy one's timer waits
/// ([`BUSY_TIMER_DELAYS`]) are both counted in it.
#[cfg(not(test))]
const IDLE_SHRINK_DELAY: Duration = Duration::from_millis(15);
#[cfg(test)]
const IDLE_SHRINK_DELAY: Duration = Duration::from_millis(5);

/// A connection is busy once this many requests in a row each came within
/// the shrink delay of the one before; a new connection's first counts from
/// its start, and requests read together count as one. Short of that it
/// gives everything back after each request: a sign-in and what a client
/// asks first, or a worker's result and its next claim, do not make a
/// connection busy.
pub(super) const BUSY_AFTER: u8 = 8;

/// A busy connection's timer is set this many shrink delays ahead, so it
/// fires about four times a second: one each delay cost a request about
/// 0.6 µs (ADR-039). When it fires, the connection is busy still if its
/// requests came once a delay since the timer was set.
pub(super) const BUSY_TIMER_DELAYS: u32 = 16;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Armed {
    None,
    Shrink,
    Idle,
}

/// What a connection gave back since its last request.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Given {
    /// Nothing: it holds what the request left.
    Nothing,
    /// What it could with a request in flight, whose reply leaves more.
    Part,
    /// All of it.
    All,
}

/// The shrink timer, as a wait for a request finds it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Timer {
    /// Not set.
    Unset,
    /// Set, and still to fire.
    Pending,
    /// Fired since the last look.
    Fired,
}

/// What a connection holds beside its reader's buffers that it gives back
/// while it waits for a request.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in super::super) enum Spare {
    /// Nothing.
    None,
    /// What a reply or two left behind.
    Small,
    /// What a burst grew.
    Grown,
}

/// Persistent per-connection idle timer and what the connection last saw of
/// the users, owned behind a single `Box` by [`super::FrameBuf`].
pub(super) struct IdleState {
    sleep: Option<Pin<Box<Sleep>>>,
    armed: Armed,
    armed_wait: Duration,
    /// The users' generation as last seen here; `None` when nothing tells
    /// of a change, and a timer checks the session instead.
    users: Option<watch::Receiver<u64>>,
    last_activity: TokioInstant,
    /// The times a waiting connection got bytes since `last_activity`: a
    /// request read in pieces, or several read together, came once.
    arrivals: u16,
    given: Given,
    /// The requests in a row that each came within the shrink delay of the
    /// one before ([`BUSY_AFTER`]).
    close: u8,
}

impl IdleState {
    pub(super) fn new(users: Option<watch::Receiver<u64>>) -> Self {
        Self {
            sleep: None,
            armed: Armed::None,
            armed_wait: Duration::ZERO,
            users,
            last_activity: TokioInstant::now(),
            arrivals: 0,
            given: Given::All,
            close: 0,
        }
    }

    pub(super) const fn last_activity(&self) -> TokioInstant {
        self.last_activity
    }

    pub(super) const fn note_activity(&mut self) {
        self.given = Given::Nothing;
    }

    const fn uses_polling(&self) -> bool {
        self.users.is_none()
    }

    fn arm_sleep(&mut self, target: TokioInstant, mode: Armed, wait: Duration) {
        if let Some(sleep) = self.sleep.as_mut() {
            if sleep.is_elapsed() || sleep.deadline() > target {
                sleep.as_mut().reset(target);
            }
        } else {
            self.sleep = Some(Box::pin(tokio::time::sleep_until(target)));
        }
        self.armed = mode;
        self.armed_wait = wait;
    }

    /// Looks at the shrink timer; a connection that holds nothing has none.
    fn poll_armed_shrink(&mut self, held: bool, wait: Duration, cx: &mut Context<'_>) -> Timer {
        if !held || self.armed != Armed::Shrink || self.armed_wait > wait {
            return Timer::Unset;
        }
        let Some(sleep) = self.sleep.as_mut() else {
            self.armed = Armed::None;
            return Timer::Unset;
        };
        if sleep.is_elapsed() || sleep.as_mut().poll(cx).is_ready() {
            self.armed = Armed::None;
            return Timer::Fired;
        }
        Timer::Pending
    }

    /// Takes note, at the first wait after a request, of when it came. A
    /// busy connection whose timer fired is busy still if requests came
    /// once a delay since the timer was set, the one that set it counted.
    fn settle_activity(&mut self, now: TokioInstant, shrink: Timer, shrink_wait: Duration) {
        let since = now.saturating_duration_since(self.last_activity);
        let quiet = if shrink == Timer::Unset {
            since >= shrink_wait
        } else {
            let came = u32::from(self.arrivals).saturating_add(1);
            shrink_wait.saturating_mul(came) < since
        };
        self.close = self.close.saturating_add(1);
        if quiet {
            self.close = 0;
        }
        self.last_activity = now;
        self.arrivals = 0;
    }

    /// Whether the connection keeps what it uses between requests.
    const fn busy(&self) -> bool {
        self.close >= BUSY_AFTER
    }

    /// Lets the connection give back again once the request that was in
    /// flight as it last did is answered: its reply left more. A push
    /// subscription does not hold this up, as it does the idle timeout.
    fn reopen_answered(&mut self, budget: &ConnBudget) {
        if self.given == Given::Part && budget.answered() {
            self.given = Given::Nothing;
        }
    }
}

/// Whether the reader holds a buffer it gives back while it waits.
fn holds_buffers(buf: &Vec<u8>, scratch: &Vec<u8>) -> bool {
    buf.capacity() > 0 || (scratch.is_empty() && scratch.capacity() > 0)
}

/// Whether a burst or a large body grew the reader's buffers past what a
/// request or two takes.
fn grew_buffers(buf: &Vec<u8>, scratch: &Vec<u8>) -> bool {
    buf.capacity() > IDLE_READ_BUF_BYTES || (scratch.is_empty() && scratch.capacity() > 0)
}

/// Gives back the read buffer, which holds no unread byte while the
/// connection waits for a request, and the emptied scratch.
fn shrink_idle_buffers(buf: &mut Vec<u8>, scratch: &mut Vec<u8>) {
    *buf = Vec::new();
    if scratch.is_empty() && scratch.capacity() > 0 {
        scratch.shrink_to(0);
    }
}

/// Releases the read and scratch buffers and the cached node budget
/// reserves of a connection that waits for a request.
pub(super) fn prepare_idle(buf: &mut Vec<u8>, scratch: &mut Vec<u8>, budget: &ConnBudget) {
    shrink_idle_buffers(buf, scratch);
    budget.release_idle_reserves();
}

/// Whether the users changed since the connection last looked and its
/// session no longer holds. Looking costs one atomic load while they stand
/// as last seen. The connection's task is woken to look when they change
/// (`Watchers`), where a future of its own cost every connection a fifth
/// of a kilobyte (ADR-039).
fn session_ended(state: &mut IdleState, holds: &mut impl FnMut() -> bool) -> bool {
    let Some(users) = state.users.as_mut() else {
        return false;
    };
    match users.has_changed() {
        Ok(false) => return false,
        Ok(true) => users.mark_unchanged(),
        // Nothing tells of a change any more: the timer checks from now on.
        Err(_) => state.users = None,
    }
    !holds()
}

fn next_deadline(
    state: &IdleState,
    now: TokioInstant,
    (idle_wait, shrink_wait, last_session_check): (Duration, Duration, TokioInstant),
    timed: bool,
) -> TokioInstant {
    // A busy connection's timer is slow, and never past the idle timeout.
    let wait = if timed {
        shrink_wait.saturating_mul(BUSY_TIMER_DELAYS).min(idle_wait)
    } else {
        idle_wait
    };
    let at = state.last_activity.checked_add(wait).unwrap_or(now);
    if state.uses_polling() {
        let check_at = last_session_check.checked_add(SESSION_CHECK).unwrap_or(now);
        check_at.min(at)
    } else {
        at
    }
}

fn check_polling_session(
    now: TokioInstant,
    last: &mut TokioInstant,
    holds: &mut impl FnMut() -> bool,
) -> bool {
    if now.saturating_duration_since(*last) < SESSION_CHECK {
        return true;
    }
    *last = now;
    holds()
}

fn poll_timer_step(
    (buf, scratch): (&mut Vec<u8>, &mut Vec<u8>),
    state: &mut IdleState,
    (idle_wait, shrink_wait, budget, spare): (Duration, Duration, &ConnBudget, Spare),
    (last_session_check, holds, on_idle): (
        &mut TokioInstant,
        &mut impl FnMut() -> bool,
        &mut impl FnMut(),
    ),
    cx: &mut Context<'_>,
) -> Option<Poll<Option<usize>>> {
    state.reopen_answered(budget);
    let held = state.given == Given::Nothing
        && (spare != Spare::None || holds_buffers(buf, scratch) || budget.has_local_reserves());
    let shrink = state.poll_armed_shrink(held, shrink_wait, cx);
    if shrink == Timer::Pending {
        return Some(Poll::Pending);
    }
    let now = TokioInstant::now();
    if state.arrivals > 0 {
        state.settle_activity(now, shrink, shrink_wait);
    }
    if state.uses_polling() && !check_polling_session(now, last_session_check, holds) {
        return Some(Poll::Ready(Some(0)));
    }
    let elapsed = now.saturating_duration_since(state.last_activity);
    if held && (!state.busy() || elapsed >= shrink_wait) {
        prepare_idle(buf, scratch, budget);
        on_idle();
        state.given = if budget.answered() {
            Given::All
        } else {
            Given::Part
        };
        return None;
    }
    if elapsed >= idle_wait {
        if !holds() || budget.idle() {
            return Some(Poll::Ready(Some(0)));
        }
        state.last_activity = now;
        *last_session_check = now;
        return None;
    }
    // A busy connection keeps the rest for its next request: the timer is
    // for what a burst grew and what was taken from the node's limits.
    let timed = held
        && (spare == Spare::Grown || grew_buffers(buf, scratch) || budget.has_local_reserves());
    let target = next_deadline(
        state,
        now,
        (idle_wait, shrink_wait, *last_session_check),
        timed,
    );
    let (mode, wait) = if timed {
        (Armed::Shrink, shrink_wait)
    } else {
        (Armed::Idle, idle_wait)
    };
    state.arm_sleep(target, mode, wait);
    let Some(sleep) = state.sleep.as_mut() else {
        return Some(Poll::Pending);
    };
    if sleep.as_mut().poll(cx).is_pending() {
        return Some(Poll::Pending);
    }
    state.armed = Armed::None;
    if state.uses_polling()
        && !check_polling_session(TokioInstant::now(), last_session_check, holds)
    {
        return Some(Poll::Ready(Some(0)));
    }
    None
}

/// Computes `(idle_wait, shrink_wait)` from a connection's idle timeout.
pub(super) fn idle_waits(idle: Duration) -> (Duration, Duration) {
    let idle_wait = idle.max(Duration::from_millis(1));
    let shrink_wait = idle_wait.min(IDLE_SHRINK_DELAY);
    (idle_wait, shrink_wait)
}

/// Polls once for the first byte of the next frame, handling `budget.is_closing()`,
/// a change of the users, deferred idle shrinking, and idle timeout without boxing.
pub(super) fn poll_first_byte<R: AsyncRead + Unpin>(
    reader: &mut R,
    (buf, scratch): (&mut Vec<u8>, &mut Vec<u8>),
    state: &mut IdleState,
    (idle_wait, shrink_wait, budget, spare): (Duration, Duration, &ConnBudget, Spare),
    (last_session_check, holds, on_idle): (
        &mut TokioInstant,
        &mut impl FnMut() -> bool,
        &mut impl FnMut(),
    ),
    cx: &mut Context<'_>,
) -> Poll<Option<usize>> {
    loop {
        let read = if buf.is_empty() {
            super::buf::poll_first_read(reader, buf, cx)
        } else {
            let mut read_buf = ReadBuf::new(buf.as_mut_slice());
            Pin::new(&mut *reader)
                .poll_read(cx, &mut read_buf)
                .map(|read| read.map_or(0, |()| read_buf.filled().len()))
        };
        if let Poll::Ready(got) = read {
            state.arrivals = state.arrivals.saturating_add(u16::from(got > 0));
            return Poll::Ready(Some(got));
        }
        if budget.is_closing() {
            return Poll::Ready(None);
        }
        if session_ended(state, holds) {
            return Poll::Ready(Some(0));
        }
        if let Some(poll) = poll_timer_step(
            (buf, scratch),
            state,
            (idle_wait, shrink_wait, budget, spare),
            (last_session_check, holds, on_idle),
            cx,
        ) {
            return poll;
        }
    }
}
