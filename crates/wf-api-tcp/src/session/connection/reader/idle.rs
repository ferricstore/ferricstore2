//! Idle-waiting and first-byte read helpers for [`super::FrameReader`]:
//! reuses a single per-connection timer and auth-watch future inside one flat
//! `poll_fn` so active depth-1 connections avoid per-frame `Box::pin`
//! allocations, Tokio timer wheel mutex contention, and premature
//! buffer/budget-reserve thrashing, while keeping the connection future
//! compact and shrinking truly idle connections after [`IDLE_SHRINK_DELAY`].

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

/// Grace period after the last received byte before shrinking grown read
/// buffers and returning cached node budget reserves. Keeps active depth-1
/// connections warm without hoarding memory across thousands of idle workers.
#[cfg(not(test))]
const IDLE_SHRINK_DELAY: Duration = Duration::from_millis(15);
#[cfg(test)]
const IDLE_SHRINK_DELAY: Duration = Duration::from_millis(5);

type AuthFuture = Pin<Box<dyn Future<Output = Option<watch::Receiver<u64>>> + Send>>;

enum AuthWatch {
    Polling,
    Idle(watch::Receiver<u64>),
    Waiting(AuthFuture),
}

async fn wait_auth_change(mut rx: watch::Receiver<u64>) -> Option<watch::Receiver<u64>> {
    rx.changed().await.ok()?;
    Some(rx)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Armed {
    None,
    Shrink,
    Idle,
}

/// Persistent per-connection idle timer and auth-watch state owned behind a
/// single `Box` by [`super::FrameReader`].
pub(super) struct IdleState {
    sleep: Option<Pin<Box<Sleep>>>,
    armed: Armed,
    armed_wait: Duration,
    auth: AuthWatch,
    last_activity: TokioInstant,
    had_activity: bool,
    shrunk: bool,
}

impl IdleState {
    pub(super) fn new(auth_watch: Option<watch::Receiver<u64>>) -> Self {
        Self {
            sleep: None,
            armed: Armed::None,
            armed_wait: Duration::ZERO,
            auth: auth_watch.map_or(AuthWatch::Polling, AuthWatch::Idle),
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
        matches!(self.auth, AuthWatch::Polling)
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

    fn arm_auth_watch(&mut self) {
        if matches!(self.auth, AuthWatch::Idle(_))
            && let AuthWatch::Idle(rx) = std::mem::replace(&mut self.auth, AuthWatch::Polling)
        {
            self.auth = AuthWatch::Waiting(Box::pin(wait_auth_change(rx)));
        }
    }
}

fn needs_buf_shrink(buf: &Vec<u8>, scratch: &Vec<u8>) -> bool {
    buf.len() > IDLE_READ_BUF_BYTES
        || buf.capacity() > IDLE_READ_BUF_BYTES
        || (scratch.is_empty() && scratch.capacity() > 0)
}

fn shrink_idle_buffers(buf: &mut Vec<u8>, scratch: &mut Vec<u8>) {
    if buf.len() > IDLE_READ_BUF_BYTES || buf.capacity() > IDLE_READ_BUF_BYTES {
        buf.truncate(IDLE_READ_BUF_BYTES);
        buf.shrink_to(IDLE_READ_BUF_BYTES);
    }
    if scratch.is_empty() && scratch.capacity() > 0 {
        scratch.shrink_to(0);
    }
}

/// Releases temporarily grown read/scratch buffers and cached node budget
/// reserves once the connection has remained quiet for [`IDLE_SHRINK_DELAY`].
pub(super) fn prepare_idle(buf: &mut Vec<u8>, scratch: &mut Vec<u8>, budget: &ConnBudget) {
    shrink_idle_buffers(buf, scratch);
    budget.release_idle_reserves();
}

enum AuthPoll {
    Pending,
    Revoked,
    Rearm,
}

fn poll_auth(
    state: &mut IdleState,
    cx: &mut Context<'_>,
    holds: &mut impl FnMut() -> bool,
) -> AuthPoll {
    state.arm_auth_watch();
    let AuthWatch::Waiting(future) = &mut state.auth else {
        return AuthPoll::Pending;
    };
    let Poll::Ready(next_rx) = future.as_mut().poll(cx) else {
        return AuthPoll::Pending;
    };
    state.auth = next_rx.map_or(AuthWatch::Polling, AuthWatch::Idle);
    if holds() {
        AuthPoll::Rearm
    } else {
        AuthPoll::Revoked
    }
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

/// Polls once for the first byte of the next frame, handling `closed`,
/// `auth_watch`, deferred idle shrinking, and idle timeout without boxing.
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
    closed: &mut Pin<Box<impl Future<Output = ()> + ?Sized>>,
    cx: &mut Context<'_>,
) -> Poll<Option<usize>> {
    loop {
        let mut read_buf = ReadBuf::new(buf.as_mut_slice());
        if let Poll::Ready(res) = Pin::new(&mut *reader).poll_read(cx, &mut read_buf) {
            return Poll::Ready(Some(res.map_or(0, |()| read_buf.filled().len())));
        }
        if closed.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        match poll_auth(state, cx, holds) {
            AuthPoll::Pending => {}
            AuthPoll::Revoked => return Poll::Ready(Some(0)),
            AuthPoll::Rearm => continue,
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

/// Waits for the first byte of the next frame, returning `None` if `closed`
/// fired, `Some(0)` on EOF / revocation / idle timeout, or `Some(n)` bytes
/// read into `buf`.
#[cfg(test)]
pub(super) fn wait_first_byte<'a, R: AsyncRead + Unpin>(
    reader: &'a mut R,
    (buf, scratch): (&'a mut Vec<u8>, &'a mut Vec<u8>),
    state: &'a mut IdleState,
    (idle, budget, extra_idle_cap): (Duration, &'a ConnBudget, bool),
    (holds, on_idle): (&'a mut impl FnMut() -> bool, &'a mut impl FnMut()),
    closed: &'a mut Pin<Box<impl Future<Output = ()>>>,
) -> impl Future<Output = Option<usize>> + 'a {
    let (idle_wait, shrink_wait) = idle_waits(idle);
    let mut last_session_check = state.last_activity;
    std::future::poll_fn(move |cx| {
        poll_first_byte(
            reader,
            (buf, scratch),
            state,
            (idle_wait, shrink_wait, budget, extra_idle_cap),
            (&mut last_session_check, holds, on_idle),
            closed,
            cx,
        )
    })
}
