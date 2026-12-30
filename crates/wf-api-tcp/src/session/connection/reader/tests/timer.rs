//! The timer of a busy connection (ADR-039).
//!
//! A busy connection keeps what it uses between requests. Its timer gives
//! back what a burst grew and what was set aside from the node's limits
//! once it goes quiet. The timer is set `BUSY_TIMER_DELAYS` shrink delays
//! ahead, a period: set one delay ahead, it fired and was set again for
//! every delay the connection stayed busy, which cost each request of a
//! connection that sends every 8 ms about 0.6 µs of the node's processor
//! time. When it fires, the connection is busy still if its requests came
//! once a delay since; if not, it gives everything back there and then.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use tokio::io::{AsyncWriteExt, DuplexStream, duplex};
use tokio::time::Instant as TokioInstant;

use super::super::super::super::budget::ConnBudget;
use super::super::super::SESSION_CHECK;
use super::super::idle::BUSY_TIMER_DELAYS;
use super::quiet::{Woken, busy, reader, request, wait_once, woken};
use super::users::{lasting, login};
use super::{
    BufDriver, FrameBuf, Spare, TestResult, encode_request_frame, make_budget, read_one_frame, rt,
};

/// An idle timeout far longer than anything these tests wait.
const IDLE: Duration = Duration::from_secs(60);

/// The shrink delay, and the period of a busy connection's timer.
fn waits() -> (Duration, Duration) {
    let (_, delay) = FrameBuf::idle_waits(IDLE);
    (delay, delay.saturating_mul(BUSY_TIMER_DELAYS))
}

/// How often the reader's task was woken as the clock moved on by `wait`
/// with nothing sent: by a timer, since nothing else wakes it then.
async fn wakes_in(woken: &Woken, wait: Duration) -> usize {
    let before = woken.0.load(Ordering::SeqCst);
    tokio::time::advance(wait).await;
    woken.0.load(Ordering::SeqCst).saturating_sub(before)
}

/// Sends a request every `gap` for `span`, each leaving reserves cached.
/// The reader's task waits after each request, and again once the gap has
/// passed, as it does when a timer wakes it. How often a timer woke it.
async fn send_for(
    (client, frames, budget): (
        &mut DuplexStream,
        &mut BufDriver<DuplexStream>,
        &Arc<ConnBudget>,
    ),
    (woken, waker): (&Woken, &Waker),
    (gap, span): (Duration, Duration),
    gave_back: &mut usize,
) -> TestResult<usize> {
    let until = TokioInstant::now()
        .checked_add(span)
        .ok_or("no such time")?;
    let mut fired = 0_usize;
    let mut id = 0_u64;
    while TokioInstant::now() < until {
        id = id.saturating_add(1);
        request(client, frames, budget, id).await?;
        drop(budget.try_admit(600).ok_or("no room for a request")?);
        if wait_once(frames, budget, Spare::None, waker, gave_back).is_ready() {
            return Err("the reader stopped waiting".into());
        }
        fired = fired.saturating_add(wakes_in(woken, gap).await);
        if wait_once(frames, budget, Spare::None, waker, gave_back).is_ready() {
            return Err("the reader stopped waiting".into());
        }
    }
    Ok(fired)
}

/// Polls once, as it waits for a request, a reader that nothing tells of a
/// change of users: it checks its session on a timer, last at `last`.
fn wait_unwatched(
    frames: &mut BufDriver<DuplexStream>,
    budget: &ConnBudget,
    waker: &Waker,
    (idle, last, holds): (Duration, &mut TokioInstant, bool),
) -> Poll<Option<usize>> {
    let (idle_wait, shrink_wait) = FrameBuf::idle_waits(idle);
    let mut cx = Context::from_waker(waker);
    frames.state.poll_idle_read(
        &mut frames.reader,
        &mut lasting((idle_wait, shrink_wait), budget, Spare::None),
        (last, &mut || login(holds), &mut || {}),
        &mut cx,
    )
}

#[test]
fn the_timer_of_a_busy_connection_fires_once_a_period_while_it_sends() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(4096);
        let budget = make_budget();
        let (_users, mut frames) = reader(server);
        let (woken, waker) = woken();
        let mut gave_back = 0_usize;
        let (delay, period) = waits();
        let gap = delay.saturating_sub(Duration::from_millis(1));
        busy(&mut client, &mut frames, &budget).await?;

        // Two periods of requests, each within the delay of the one before.
        let fired = send_for(
            (&mut client, &mut frames, &budget),
            (&woken, &waker),
            (gap, period.saturating_mul(2)),
            &mut gave_back,
        )
        .await?;
        assert!(budget.has_local_reserves(), "given back while it sent");
        assert_eq!(gave_back, 0, "gave back while it sent");
        assert!(fired <= 2, "its timer fired {fired} times in two periods");

        // It stops. The timer finds it quiet at its next firing.
        assert_eq!(wakes_in(&woken, period).await, 1, "no timer for reserves");
        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert!(!budget.has_local_reserves(), "kept once quiet");
        assert_eq!(gave_back, 1);
        Ok(())
    })
}

#[test]
fn the_reserves_of_a_busy_connection_are_given_back_by_the_timer() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(4096);
        let budget = make_budget();
        let (_users, mut frames) = reader(server);
        let (woken, waker) = woken();
        let mut gave_back = 0_usize;
        let (delay, period) = waits();
        let most = delay.saturating_sub(Duration::from_millis(1));
        let tick = Duration::from_millis(1);
        busy(&mut client, &mut frames, &budget).await?;

        // Two more requests close together; each leaves reserves cached.
        // The first sets the timer, a period ahead.
        request(&mut client, &mut frames, &budget, 1).await?;
        drop(budget.try_admit(600).ok_or("no room for a request")?);
        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert!(budget.has_local_reserves(), "given back between requests");

        tokio::time::advance(most).await;
        request(&mut client, &mut frames, &budget, 2).await?;
        drop(budget.try_admit(600).ok_or("no room for a request")?);
        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert!(budget.has_local_reserves(), "given back between requests");
        assert_eq!(gave_back, 0);

        // Quiet from here, the timer fires once, when its period is over.
        let rest = period.saturating_sub(most).saturating_sub(tick);
        let early = wakes_in(&woken, rest).await;
        assert_eq!(early, 0, "the timer fired before its period was over");
        assert_eq!(wakes_in(&woken, tick).await, 1, "no timer for reserves");

        // One request in a period does not keep a connection busy: all of
        // it goes back at this firing, and no timer is set again.
        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert!(!budget.has_local_reserves(), "kept once quiet");
        assert_eq!(gave_back, 1);
        let again = wakes_in(&woken, period.saturating_mul(2)).await;
        assert_eq!(again, 0, "a timer was set again");
        Ok(())
    })
}

/// A connection that was busy and now sends less often than once a delay
/// is not kept busy by a timer that finds a request in every period.
#[test]
fn a_connection_that_slows_down_is_busy_no_more_once_its_timer_fires() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(4096);
        let budget = make_budget();
        let (_users, mut frames) = reader(server);
        let (woken, waker) = woken();
        let mut gave_back = 0_usize;
        let (delay, period) = waits();
        let gap = delay.saturating_mul(2);
        busy(&mut client, &mut frames, &budget).await?;

        // A period of requests two delays apart.
        let fired = send_for(
            (&mut client, &mut frames, &budget),
            (&woken, &waker),
            (gap, period),
            &mut gave_back,
        )
        .await?;
        assert_eq!(fired, 1, "the timer of a busy connection");
        assert!(!budget.has_local_reserves(), "kept by a slower connection");

        // From here each request leaves nothing and sets no timer.
        let before = gave_back;
        let fired = send_for(
            (&mut client, &mut frames, &budget),
            (&woken, &waker),
            (gap, gap.saturating_mul(3)),
            &mut gave_back,
        )
        .await?;
        assert_eq!(fired, 0, "a timer was set");
        assert_eq!(gave_back, before.saturating_add(3), "kept between requests");
        assert!(!budget.has_local_reserves(), "kept the node's bytes");
        Ok(())
    })
}

/// What a busy connection is asked for is counted as its requests come: a
/// large one, read in many pieces, is one request.
#[test]
fn a_large_request_read_in_pieces_counts_as_one() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(512 * 1024);
        let budget = make_budget();
        let (_users, mut frames) = reader(server);
        let (woken, waker) = woken();
        let mut gave_back = 0_usize;
        let (_, period) = waits();
        busy(&mut client, &mut frames, &budget).await?;

        // A request sets the timer. One more follows in its period, of
        // 300 KiB: the reader takes it in some twenty pieces.
        request(&mut client, &mut frames, &budget, 1).await?;
        drop(budget.try_admit(600).ok_or("no room for a request")?);
        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        let large = vec![7_u8; 300 * 1024];
        client.write_all(&encode_request_frame(2, &large)?).await?;
        let (id, body, in_pieces) = read_one_frame(&mut frames, &budget, IDLE).await?;
        assert_eq!((id, body.len(), in_pieces), (2, large.len(), true));
        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert_eq!(gave_back, 0);

        // Two requests in a period do not keep a connection busy.
        assert_eq!(wakes_in(&woken, period).await, 1, "no timer for reserves");
        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert!(!budget.has_local_reserves(), "counted piece by piece");
        assert_eq!(frames.state.held_bytes(), 0, "kept its buffers");
        assert_eq!(gave_back, 1);
        Ok(())
    })
}

/// The timer of a busy connection is never set past the next check of its
/// session, where a timer checks it.
#[test]
fn a_busy_connection_with_no_watcher_checks_its_session_on_time() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(4096);
        let budget = make_budget();
        let mut frames = BufDriver::new(server, None);
        let (woken, waker) = woken();
        let (delay, _) = waits();
        // The check is due sooner than a period from now.
        let due = delay.saturating_mul(4);
        busy(&mut client, &mut frames, &budget).await?;

        request(&mut client, &mut frames, &budget, 1).await?;
        drop(budget.try_admit(600).ok_or("no room for a request")?);
        let mut last = TokioInstant::now()
            .checked_sub(SESSION_CHECK.saturating_sub(due))
            .ok_or("no such time")?;
        let waits = wait_unwatched(&mut frames, &budget, &waker, (IDLE, &mut last, true));
        assert!(waits.is_pending());

        let woke = wakes_in(&woken, due).await;
        assert_eq!(woke, 1, "nothing woke it to check its session");
        // The session has ended meanwhile.
        let waits = wait_unwatched(&mut frames, &budget, &waker, (IDLE, &mut last, false));
        assert_eq!(waits, Poll::Ready(Some(0)), "its session was not checked");
        Ok(())
    })
}

/// Nor is it set past the connection's idle timeout.
#[test]
fn a_busy_connection_is_closed_at_its_idle_timeout() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(4096);
        let budget = make_budget();
        let mut frames = BufDriver::new(server, None);
        let (woken, waker) = woken();
        let (_, period) = waits();
        let idle = period.checked_div(2).ok_or("no period")?;
        busy(&mut client, &mut frames, &budget).await?;

        request(&mut client, &mut frames, &budget, 1).await?;
        drop(budget.try_admit(600).ok_or("no room for a request")?);
        let mut last = TokioInstant::now();
        let waits = wait_unwatched(&mut frames, &budget, &waker, (idle, &mut last, true));
        assert!(waits.is_pending());

        let woke = wakes_in(&woken, idle).await;
        assert_eq!(woke, 1, "nothing woke it at its idle timeout");
        let waits = wait_unwatched(&mut frames, &budget, &waker, (idle, &mut last, true));
        assert_eq!(waits, Poll::Ready(Some(0)), "open past its idle timeout");
        Ok(())
    })
}
