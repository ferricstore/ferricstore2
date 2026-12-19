//! What a waiting reader gives back, and when (ADR-039).
//!
//! A request to a connection that is not busy leaves nothing behind: the
//! reader gives its buffer and its cached reserves back at once, and sets
//! no timer for it. A timer and one more wake for each such request cost
//! the node about 3 µs of processor time. A connection is busy once
//! `BUSY_AFTER` requests in a row each came within the shrink delay of the
//! one before, and is not again after a quiet spell. A busy connection
//! keeps what it uses; its timer is set only for what grew or was set
//! aside from the node's limits, and the rest goes at its next wake.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use tokio::io::{AsyncWriteExt, DuplexStream, duplex};
use tokio::sync::watch;

use super::super::super::super::budget::ConnBudget;
use super::super::idle::BUSY_AFTER;
use super::{
    BufDriver, FrameBuf, IDLE_READ_BUF_BYTES, Spare, TestResult, encode_request_frame, make_budget,
    read_one_frame, rt,
};

/// Longer than the shrink delay: a request after it came after a quiet
/// spell.
const QUIET: Duration = Duration::from_millis(50);
/// Well past the shrink delay: a timer set for it has fired by then.
const LATER: Duration = Duration::from_millis(100);
const IDLE: Duration = Duration::from_secs(60);

struct Woken(AtomicUsize);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn woken() -> (Arc<Woken>, Waker) {
    let woken = Arc::new(Woken(AtomicUsize::new(0)));
    (Arc::clone(&woken), Waker::from(woken))
}

/// How often the reader's task was woken while `wait` passed with nothing
/// sent: by a timer, since nothing else wakes it then.
async fn timer_wakes(woken: &Woken, wait: Duration) -> usize {
    let before = woken.0.load(Ordering::SeqCst);
    tokio::time::sleep(wait).await;
    woken.0.load(Ordering::SeqCst).saturating_sub(before)
}

/// A reader on a server that watches its users, as a node's is.
fn reader(server: DuplexStream) -> (watch::Sender<u64>, BufDriver<DuplexStream>) {
    let (users, seen) = watch::channel(0_u64);
    (users, BufDriver::new(server, Some(seen)))
}

/// Polls the reader once as it waits for its next request, which is what
/// a connection's task does once it answered one. `gave_back` counts the
/// times the reader told the rest of the connection to give back too.
fn wait_once(
    frames: &mut BufDriver<DuplexStream>,
    budget: &ConnBudget,
    spare: Spare,
    waker: &Waker,
    gave_back: &mut usize,
) -> Poll<Option<usize>> {
    let (idle_wait, shrink_wait) = FrameBuf::idle_waits(IDLE);
    let mut last = frames.state.last_activity();
    let mut cx = Context::from_waker(waker);
    frames.state.poll_idle_read(
        &mut frames.reader,
        (idle_wait, shrink_wait, budget, spare),
        (&mut last, &mut || true, &mut || {
            *gave_back = gave_back.saturating_add(1);
        }),
        &mut cx,
    )
}

/// Writes one request and reads it, as a connection does before it
/// answers.
async fn request(
    client: &mut DuplexStream,
    frames: &mut BufDriver<DuplexStream>,
    budget: &ConnBudget,
    id: u64,
) -> TestResult {
    client
        .write_all(&encode_request_frame(id, b"ping")?)
        .await?;
    let (got, _, _) = read_one_frame(frames, budget, IDLE).await?;
    if got == id {
        Ok(())
    } else {
        Err(format!("read request {got}, sent {id}").into())
    }
}

/// Makes a connection busy: requests one right behind the other, until it
/// keeps what it uses between them.
pub(super) async fn busy(
    client: &mut DuplexStream,
    frames: &mut BufDriver<DuplexStream>,
    budget: &ConnBudget,
) -> TestResult {
    let mut gave_back = 0_usize;
    for id in 0..u64::from(BUSY_AFTER) {
        request(client, frames, budget, id.saturating_add(1_000)).await?;
        let waits = wait_once(frames, budget, Spare::None, Waker::noop(), &mut gave_back);
        if waits.is_ready() {
            return Err("the reader stopped waiting".into());
        }
    }
    Ok(())
}

#[test]
fn a_request_after_a_quiet_spell_leaves_no_buffer_and_sets_no_timer() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(4096);
        let budget = make_budget();
        let (_users, mut frames) = reader(server);
        let (woken, waker) = woken();
        let mut gave_back = 0_usize;
        busy(&mut client, &mut frames, &budget).await?;

        tokio::time::sleep(QUIET).await;
        request(&mut client, &mut frames, &budget, 1).await?;
        assert_eq!(frames.state.buf.capacity(), IDLE_READ_BUF_BYTES);

        // Answered, the connection waits for its next request.
        let waits = wait_once(&mut frames, &budget, Spare::Small, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert_eq!(frames.state.buf.capacity(), 0, "kept its read buffer");
        assert_eq!(gave_back, 1, "the writer was not told to give back");
        assert_eq!(
            timer_wakes(&woken, LATER).await,
            0,
            "a timer was set for a request that came after a quiet spell"
        );

        // The next one, as quiet before it, is read and leaves as little.
        request(&mut client, &mut frames, &budget, 2).await?;
        let waits = wait_once(&mut frames, &budget, Spare::Small, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert_eq!(frames.state.buf.capacity(), 0);
        assert_eq!(gave_back, 2);
        Ok(())
    })
}

#[test]
fn a_request_after_a_quiet_spell_gives_cached_reserves_back_at_once() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(4096);
        let budget = make_budget();
        let (_users, mut frames) = reader(server);
        let (woken, waker) = woken();
        let mut gave_back = 0_usize;
        busy(&mut client, &mut frames, &budget).await?;

        tokio::time::sleep(QUIET).await;
        request(&mut client, &mut frames, &budget, 1).await?;
        // Its bytes were admitted and, answered, came back: the connection
        // keeps what it took from the node's limits for the next request.
        drop(budget.try_admit(600).ok_or("no room for a request")?);
        assert!(budget.has_local_reserves());

        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert!(!budget.has_local_reserves(), "kept the node's bytes");
        assert_eq!(timer_wakes(&woken, LATER).await, 0, "a timer was set");
        Ok(())
    })
}

#[test]
fn what_a_reply_leaves_is_given_back_once_its_request_is_answered() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(4096);
        let budget = make_budget();
        let (_users, mut frames) = reader(server);
        let (woken, waker) = woken();
        let mut gave_back = 0_usize;
        busy(&mut client, &mut frames, &budget).await?;

        tokio::time::sleep(QUIET).await;
        request(&mut client, &mut frames, &budget, 1).await?;
        // A shard has the request: it holds its permits.
        let in_flight = budget.try_admit(600).ok_or("no room for a request")?;
        assert!(!budget.idle());

        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert_eq!(frames.state.buf.capacity(), 0, "kept its read buffer");
        assert_eq!(gave_back, 1);

        // Still in flight, there is nothing more to give back.
        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert_eq!(gave_back, 1, "gave back twice for one request in flight");

        // Its reply is written: the permits come back, and the writer
        // holds what the reply grew.
        drop(in_flight);
        assert!(budget.idle());
        assert!(budget.has_local_reserves());
        let waits = wait_once(&mut frames, &budget, Spare::Small, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert_eq!(gave_back, 2, "what the reply left was kept");
        assert!(!budget.has_local_reserves(), "kept the node's bytes");
        assert_eq!(timer_wakes(&woken, LATER).await, 0, "a timer was set");
        Ok(())
    })
}

#[test]
fn a_reply_leaves_nothing_on_a_connection_the_node_pushes_work_to() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(4096);
        let budget = make_budget();
        let (_users, mut frames) = reader(server);
        let (woken, waker) = woken();
        let mut gave_back = 0_usize;
        // A subscription: the connection is not idle while it stands.
        budget.add_subscription();

        request(&mut client, &mut frames, &budget, 1).await?;
        let in_flight = budget.try_admit(600).ok_or("no room for a request")?;
        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert_eq!(gave_back, 1);

        // Its reply is written. The bytes it took of the node's outbound
        // limit stay with a connection that is not idle.
        drop(in_flight.charge(64).ok_or("no room for a reply")?);
        assert!(!budget.idle());
        let waits = wait_once(&mut frames, &budget, Spare::Small, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert_eq!(gave_back, 2, "what the reply left was kept");

        // With no more to give, it does not go round again.
        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert_eq!(gave_back, 2);
        assert_eq!(timer_wakes(&woken, LATER).await, 0, "a timer was set");
        Ok(())
    })
}

#[test]
fn a_connection_that_is_not_busy_gives_back_after_each_request() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(4096);
        let budget = make_budget();
        let (_users, mut frames) = reader(server);
        let (woken, waker) = woken();
        let mut gave_back = 0_usize;

        // A sign-in and what a client asks first, or a worker's result and
        // its next claim: one right behind the other, and too few to make
        // the connection busy.
        for id in 1..u64::from(BUSY_AFTER) {
            request(&mut client, &mut frames, &budget, id).await?;
            let waits = wait_once(&mut frames, &budget, Spare::Small, &waker, &mut gave_back);
            assert!(waits.is_pending());
            assert_eq!(frames.state.buf.capacity(), 0, "kept its read buffer");
        }
        let few = usize::from(BUSY_AFTER).saturating_sub(1);
        assert_eq!(gave_back, few);
        assert_eq!(timer_wakes(&woken, LATER).await, 0, "a timer was set");
        Ok(())
    })
}

#[test]
fn a_busy_connection_keeps_its_buffer_and_sets_no_timer_for_it() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(4096);
        let budget = make_budget();
        let (_users, mut frames) = reader(server);
        let (woken, waker) = woken();
        let mut gave_back = 0_usize;
        busy(&mut client, &mut frames, &budget).await?;

        request(&mut client, &mut frames, &budget, 1).await?;
        let waits = wait_once(&mut frames, &budget, Spare::Small, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert_eq!(
            frames.state.buf.capacity(),
            IDLE_READ_BUF_BYTES,
            "gave back a buffer its next request needs"
        );
        assert_eq!(gave_back, 0);
        assert_eq!(
            timer_wakes(&woken, LATER).await,
            0,
            "a timer was set for a buffer of the first size"
        );

        // Whatever wakes the task next, it gives back what it kept.
        let waits = wait_once(&mut frames, &budget, Spare::Small, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert_eq!(frames.state.buf.capacity(), 0, "kept once quiet");
        assert_eq!(gave_back, 1);
        Ok(())
    })
}

/// How often the reader's task was woken as the clock moved on by `wait`.
async fn wakes_in(woken: &Woken, wait: Duration) -> usize {
    let before = woken.0.load(Ordering::SeqCst);
    tokio::time::advance(wait).await;
    woken.0.load(Ordering::SeqCst).saturating_sub(before)
}

#[test]
fn the_reserves_of_a_busy_connection_are_given_back_by_the_timer() -> TestResult {
    rt(true)?.block_on(async {
        let (mut client, server) = duplex(4096);
        let budget = make_budget();
        let (_users, mut frames) = reader(server);
        let (woken, waker) = woken();
        let mut gave_back = 0_usize;
        let (_, shrink_wait) = FrameBuf::idle_waits(IDLE);
        let most = shrink_wait.saturating_sub(Duration::from_millis(1));
        busy(&mut client, &mut frames, &budget).await?;

        // Two more requests close together; each leaves reserves cached.
        request(&mut client, &mut frames, &budget, 1).await?;
        drop(budget.try_admit(600).ok_or("no room for a request")?);
        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert!(budget.has_local_reserves(), "given back between requests");

        // The second comes just before the timer fires. The timer does not
        // make it a request after a quiet spell.
        tokio::time::advance(most).await;
        request(&mut client, &mut frames, &budget, 2).await?;
        drop(budget.try_admit(600).ok_or("no room for a request")?);
        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        let fired = wakes_in(&woken, Duration::from_millis(1)).await;
        assert_eq!(fired, 1, "no timer for reserves");
        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert!(budget.has_local_reserves(), "given back between requests");
        assert_eq!(gave_back, 0);

        // Quiet for the delay, the timer fires and they go back.
        assert_eq!(wakes_in(&woken, shrink_wait).await, 1, "no timer");
        let waits = wait_once(&mut frames, &budget, Spare::None, &waker, &mut gave_back);
        assert!(waits.is_pending());
        assert!(!budget.has_local_reserves(), "kept once quiet");
        assert_eq!(gave_back, 1);
        Ok(())
    })
}
