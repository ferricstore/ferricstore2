//! Idle-waiting and first-byte read helpers for [`super::FrameBuf`]:
//! reuses a single per-connection timer inside one flat `poll_fn` so active
//! depth-1 connections avoid per-frame `Box::pin` allocations, Tokio timer
//! wheel mutex contention, and premature buffer/budget-reserve thrashing,
//! while keeping the connection future compact and shrinking truly idle
//! connections after [`IDLE_SHRINK_DELAY`].

use std::future::Future;
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::watch;
use tokio::time::{Instant as TokioInstant, Sleep};

use super::super::super::budget::ConnBudget;
use super::super::SESSION_CHECK;
use super::IDLE_READ_BUF_BYTES;

/// Grace period after the last received byte before shrinking grown read
/// buffers and returning cached node budget reserves. Keeps active depth-1
/// connections warm without hoarding memory across thousands of idle workers.
#[cfg(not(test))]
const IDLE_SHRINK_DELAY: Duration = Duration::from_millis(15);
#[cfg(test)]
const IDLE_SHRINK_DELAY: Duration = Duration::from_millis(5);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Armed {
    None,
    Shrink,
    Idle,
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
    had_activity: bool,
    shrunk: bool,
}

impl IdleState {
    pub(super) fn new(users: Option<watch::Receiver<u64>>) -> Self {
        Self {
            sleep: None,
            armed: Armed::None,
            armed_wait: Duration::ZERO,
            users,
            last_activity: TokioInstant::now(),
            had_activity: false,
            shrunk: true,
        }
    }

    pub(super) const fn last_activity(&self) -> TokioInstant {
        self.last_activity
    }

    pub(super) const fn note_activity(&mut self) {
        self.had_activity = true;
        self.shrunk = false;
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

    fn poll_armed_shrink(&mut self, shrink_wait: Duration, cx: &mut Context<'_>) -> bool {
        if self.armed != Armed::Shrink || self.armed_wait > shrink_wait {
            return false;
        }
        let Some(sleep) = self.sleep.as_mut() else {
            self.armed = Armed::None;
            return false;
        };
        if sleep.is_elapsed() || sleep.as_mut().poll(cx).is_ready() {
            self.armed = Armed::None;
            return false;
        }
        true
    }
}

fn needs_buf_shrink(buf: &Vec<u8>, scratch: &Vec<u8>) -> bool {
    buf.capacity() > 0 || (scratch.is_empty() && scratch.capacity() > 0)
}

/// Gives back the read buffer, which holds no unread byte while the
/// connection waits for a request, and the emptied scratch.
fn shrink_idle_buffers(buf: &mut Vec<u8>, scratch: &mut Vec<u8>) {
    *buf = Vec::new();
    if scratch.is_empty() && scratch.capacity() > 0 {
        scratch.shrink_to(0);
    }
}

/// Reads a request's first bytes for a connection that holds no read
/// buffer, and gives it one with the bytes in it. The bytes are read onto
/// the stack, so a connection that only waits costs no buffer.
fn poll_first_read<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    cx: &mut Context<'_>,
) -> Poll<usize> {
    let mut first = [MaybeUninit::<u8>::uninit(); IDLE_READ_BUF_BYTES];
    let mut read_buf = ReadBuf::uninit(&mut first);
    let Poll::Ready(read) = Pin::new(reader).poll_read(cx, &mut read_buf) else {
        return Poll::Pending;
    };
    let filled = read_buf.filled();
    if read.is_err() || filled.is_empty() {
        return Poll::Ready(0);
    }
    let mut fresh = vec![0_u8; IDLE_READ_BUF_BYTES];
    if let Some(start) = fresh.get_mut(..filled.len()) {
        start.copy_from_slice(filled);
    }
    *buf = fresh;
    Poll::Ready(filled.len())
}

/// Releases temporarily grown read/scratch buffers and cached node budget
/// reserves once the connection has remained quiet for [`IDLE_SHRINK_DELAY`].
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
    needs_shrink: bool,
) -> TokioInstant {
    if needs_shrink {
        return state.last_activity.checked_add(shrink_wait).unwrap_or(now);
    }
    let idle_at = state.last_activity.checked_add(idle_wait).unwrap_or(now);
    if state.uses_polling() {
        let check_at = last_session_check.checked_add(SESSION_CHECK).unwrap_or(now);
        check_at.min(idle_at)
    } else {
        idle_at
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
    (idle_wait, shrink_wait, budget, extra_idle_cap): (Duration, Duration, &ConnBudget, bool),
    (last_session_check, holds, on_idle): (
        &mut TokioInstant,
        &mut impl FnMut() -> bool,
        &mut impl FnMut(),
    ),
    cx: &mut Context<'_>,
) -> Option<Poll<Option<usize>>> {
    let needs_shrink = !state.shrunk
        && (extra_idle_cap || needs_buf_shrink(buf, scratch) || budget.has_local_reserves());
    if needs_shrink && state.poll_armed_shrink(shrink_wait, cx) {
        return Some(Poll::Pending);
    }
    let now = TokioInstant::now();
    if state.had_activity {
        state.last_activity = now;
        state.had_activity = false;
    }
    if state.uses_polling() && !check_polling_session(now, last_session_check, holds) {
        return Some(Poll::Ready(Some(0)));
    }
    let elapsed = now.saturating_duration_since(state.last_activity);
    if needs_shrink && elapsed >= shrink_wait {
        prepare_idle(buf, scratch, budget);
        on_idle();
        state.shrunk = true;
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
    let target = next_deadline(
        state,
        now,
        (idle_wait, shrink_wait, *last_session_check),
        needs_shrink,
    );
    let (mode, wait) = if needs_shrink {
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
    (idle_wait, shrink_wait, budget, extra_idle_cap): (Duration, Duration, &ConnBudget, bool),
    (last_session_check, holds, on_idle): (
        &mut TokioInstant,
        &mut impl FnMut() -> bool,
        &mut impl FnMut(),
    ),
    cx: &mut Context<'_>,
) -> Poll<Option<usize>> {
    loop {
        let read = if buf.is_empty() {
            poll_first_read(reader, buf, cx)
        } else {
            let mut read_buf = ReadBuf::new(buf.as_mut_slice());
            Pin::new(&mut *reader)
                .poll_read(cx, &mut read_buf)
                .map(|read| read.map_or(0, |()| read_buf.filled().len()))
        };
        if let Poll::Ready(got) = read {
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
            (idle_wait, shrink_wait, budget, extra_idle_cap),
            (last_session_check, holds, on_idle),
            cx,
        ) {
            return poll;
        }
    }
}
