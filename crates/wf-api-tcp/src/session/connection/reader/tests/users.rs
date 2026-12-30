//! A reader that waits for a request, as the users change.
//!
//! The reader looks at the users when its task is woken; its server wakes
//! every connection's task at a change (ADR-039).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tokio::io::duplex;
use tokio::sync::watch;
use tokio::time::Instant as TokioInstant;

use super::super::super::super::budget::ConnBudget;
use super::super::super::super::watchers::Watchers;
use super::super::idle::IdleState;
use super::super::{Login, Spare, Waits};
use super::{BufDriver, TestResult, make_budget, rt};

/// The waits of a connection whose login has no end.
pub(super) fn lasting(
    (idle, shrink): (Duration, Duration),
    budget: &ConnBudget,
    spare: Spare,
) -> Waits<'_> {
    Waits {
        idle,
        shrink,
        budget,
        spare,
        ends: None,
    }
}

/// A session without an end, by whether it holds.
pub(super) const fn login(holds: bool) -> Login {
    if holds {
        Login::Holds(None)
    } else {
        Login::Over
    }
}

/// What a reader keeps while it waits: a timer, and the users as it last
/// saw them. It keeps no future of its own to hear of a change.
#[test]
fn a_waiting_reader_keeps_no_future_to_hear_of_a_change_of_users() {
    let idle = std::mem::size_of::<IdleState>();
    assert!(idle <= 64, "IdleState = {idle}");
}

#[test]
fn auth_watch_closes_idle_reader_immediately_without_1s_polling() -> TestResult {
    rt(false)?.block_on(async {
        let (_client, server) = duplex(4096);
        let budget = make_budget();
        let watchers = Arc::new(Watchers::default());
        let (tx, rx) = watch::channel(0_u64);
        let mut frames = BufDriver::watched(server, Some(rx), &watchers);
        let holds = Arc::new(AtomicBool::new(true));
        let revoke = Arc::clone(&holds);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            revoke.store(false, Ordering::Release);
            tx.send_replace(1);
            watchers.wake();
        });
        let started = Instant::now();
        let header = frames
            .read_header(Duration::from_secs(60), &budget, &mut || {
                holds.load(Ordering::Acquire)
            })
            .await;
        let elapsed = started.elapsed();
        assert!(header.is_none());
        assert!(
            elapsed < Duration::from_millis(400),
            "expected immediate watch wake, took {elapsed:?}"
        );
        Ok(())
    })
}

#[test]
fn auth_watch_spares_valid_session_and_honors_idle_and_active_subscriptions() -> TestResult {
    rt(false)?.block_on(async {
        // Unrelated auth change while valid does not close; idle timeout still fires.
        let (_client, server) = duplex(4096);
        let budget = make_budget();
        let watchers = Arc::new(Watchers::default());
        let (tx, rx) = watch::channel(0_u64);
        let mut frames = BufDriver::watched(server, Some(rx), &watchers);
        let waking = Arc::clone(&watchers);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            tx.send_replace(1);
            waking.wake();
        });
        let started = Instant::now();
        let header = frames
            .read_header(Duration::from_millis(90), &budget, &mut || true)
            .await;
        assert!(header.is_none());
        assert!(started.elapsed() >= Duration::from_millis(75));

        // Active subscription spares idle timeout until revoked via auth watch.
        let (_client2, server2) = duplex(4096);
        let active_budget = make_budget();
        active_budget.add_subscription();
        let (tx2, rx2) = watch::channel(0_u64);
        let mut frames2 = BufDriver::watched(server2, Some(rx2), &watchers);
        let holds = Arc::new(AtomicBool::new(true));
        let revoke = Arc::clone(&holds);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            revoke.store(false, Ordering::Release);
            tx2.send_replace(1);
            watchers.wake();
        });
        let started = Instant::now();
        let header = frames2
            .read_header(Duration::from_millis(40), &active_budget, &mut || {
                holds.load(Ordering::Acquire)
            })
            .await;
        assert!(header.is_none());
        assert!(started.elapsed() >= Duration::from_millis(100));
        active_budget.remove_subscription();
        Ok(())
    })
}

/// A change the reader's task was not woken for is seen when it next
/// wakes: the reader looks at the users each time, whatever woke it.
#[test]
fn a_reader_sees_a_change_of_users_whatever_woke_it() -> TestResult {
    rt(true)?.block_on(async {
        let (_client, server) = duplex(4096);
        let budget = make_budget();
        let (tx, rx) = watch::channel(0_u64);
        let mut frames = BufDriver::new(server, Some(rx));
        let holds = Arc::new(AtomicBool::new(true));
        let revoke = Arc::clone(&holds);
        // Nothing wakes the reader for the change.
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            revoke.store(false, Ordering::Release);
            tx.send_replace(1);
            std::future::pending::<()>().await;
        });
        let started = tokio::time::Instant::now();
        let mut held = || holds.load(Ordering::Acquire);
        let mut read = Box::pin(frames.read_header(Duration::from_secs(60), &budget, &mut held));
        // Something else wakes its task every 10 ms.
        let mut other = tokio::time::interval(Duration::from_millis(10));
        let header = std::future::poll_fn(|cx| {
            while other.poll_tick(cx).is_ready() {}
            read.as_mut().poll(cx)
        })
        .await;
        assert!(header.is_none());
        let waited = started.elapsed();
        assert!(
            waited >= Duration::from_millis(30) && waited < Duration::from_secs(1),
            "the change was seen after {waited:?}"
        );
        Ok(())
    })
}

/// With its server's watcher gone, nothing tells a reader of a change:
/// it checks its session on a timer from then on, as a reader of a server
/// that never watched its users does.
#[test]
fn a_reader_whose_users_are_no_longer_watched_checks_its_session_on_a_timer() -> TestResult {
    rt(true)?.block_on(async {
        let (_client, server) = duplex(4096);
        let budget = make_budget();
        let (tx, rx) = watch::channel(0_u64);
        let mut frames = BufDriver::new(server, Some(rx));
        drop(tx);
        let started = tokio::time::Instant::now();
        let header = frames
            .read_header(Duration::from_secs(60), &budget, &mut || {
                started.elapsed() < Duration::from_millis(1_500)
            })
            .await;
        let waited = started.elapsed();
        assert!(header.is_none());
        assert!(
            waited >= Duration::from_millis(1_500) && waited < Duration::from_secs(5),
            "the session was found ended after {waited:?}"
        );
        Ok(())
    })
}

/// Reads from `frames`, whose login ends when `ends` says as it is asked and
/// `known` says before, until the reader gives up; how long that took.
async fn read_until_over(
    frames: &mut BufDriver<tokio::io::DuplexStream>,
    known: impl Fn() -> Option<TokioInstant>,
    ends: impl Fn() -> Option<TokioInstant>,
) -> Result<Duration, Box<dyn std::error::Error>> {
    let budget = make_budget();
    let idle_wait = Duration::from_secs(60);
    let began = TokioInstant::now();
    let mut last = began;
    let read = std::future::poll_fn(|cx| {
        let mut waits = Waits {
            ends: known(),
            ..lasting((idle_wait, Duration::from_millis(5)), &budget, Spare::None)
        };
        let ask = (&mut last, &mut || Login::Holds(ends()), &mut || {});
        frames
            .state
            .poll_idle_read(&mut frames.reader, &mut waits, ask, cx)
    })
    .await;
    if read == Some(0) {
        Ok(began.elapsed())
    } else {
        Err(format!("read {read:?}").into())
    }
}

/// ADR-062: the login's end closes a connection that waits, long before its
/// idle timeout and with nobody waking it.
#[test]
fn a_waiting_reader_gives_up_when_its_login_ends() -> TestResult {
    rt(true)?.block_on(async {
        for watched in [true, false] {
            let (_client, server) = duplex(4096);
            let (_tx, rx) = watch::channel(0_u64);
            let mut frames = BufDriver::new(server, watched.then_some(rx));
            let ends = TokioInstant::now().checked_add(Duration::from_secs(7));
            let took = read_until_over(&mut frames, || ends, || ends).await?;
            let secs = took.as_secs_f64();
            assert!((7.0..7.01).contains(&secs), "watched {watched}: {took:?}");
        }
        Ok(())
    })
}

/// A login renewed while its connection waits: the timer set for the old end
/// fires and finds a new one.
#[test]
fn a_waiting_reader_follows_a_renewed_login() -> TestResult {
    rt(true)?.block_on(async {
        let (_client, server) = duplex(4096);
        let (_tx, rx) = watch::channel(0_u64);
        let mut frames = BufDriver::new(server, Some(rx));
        let began = TokioInstant::now();
        let ends = || {
            let renewed = began.elapsed() >= Duration::from_secs(3);
            began.checked_add(Duration::from_secs(if renewed { 11 } else { 3 }))
        };
        let took = read_until_over(&mut frames, ends, ends).await?;
        let secs = took.as_secs_f64();
        assert!((11.0..11.01).contains(&secs), "{took:?}");
        Ok(())
    })
}

/// Its issuer was given more time just before it ended: the connection was
/// not told yet, and looks before it closes.
#[test]
fn a_reader_looks_again_at_the_end_it_knew() -> TestResult {
    rt(true)?.block_on(async {
        let (_client, server) = duplex(4096);
        let (_tx, rx) = watch::channel(0_u64);
        let mut frames = BufDriver::new(server, Some(rx));
        let began = TokioInstant::now();
        let after = |secs| began.checked_add(Duration::from_secs(secs));
        // It knows the later end once it looked.
        let looked = std::cell::Cell::new(false);
        let known = || after(if looked.get() { 9 } else { 4 });
        let ends = || {
            looked.set(true);
            after(9)
        };
        let took = read_until_over(&mut frames, known, ends).await?;
        let secs = took.as_secs_f64();
        assert!((9.0..9.01).contains(&secs), "{took:?}");
        Ok(())
    })
}

/// A change of the users may give the login an end it did not have as the
/// reader began to wait: the reader waits for that one from then on.
#[test]
fn a_reader_waits_for_the_end_its_login_is_given() -> TestResult {
    rt(true)?.block_on(async {
        let (_client, server) = duplex(4096);
        let watchers = Arc::new(Watchers::default());
        let (tx, rx) = watch::channel(0_u64);
        let mut frames = BufDriver::watched(server, Some(rx), &watchers);
        let began = TokioInstant::now();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            tx.send_replace(1);
            watchers.wake();
            std::future::pending::<()>().await;
        });
        let budget = make_budget();
        let ends = began + Duration::from_millis(400);
        // What the connection knows of its session until it looks again.
        let mut known = None;
        let mut last = began;
        let read = std::future::poll_fn(|cx| {
            frames.watching.keep(cx.waker());
            let waits = (Duration::from_secs(60), Duration::from_millis(5));
            let mut waits = Waits {
                ends: known,
                ..lasting(waits, &budget, Spare::None)
            };
            let mut look = || {
                known = Some(ends);
                Login::Holds(known)
            };
            let ask = (&mut last, &mut look, &mut || {});
            frames
                .state
                .poll_idle_read(&mut frames.reader, &mut waits, ask, cx)
        })
        .await;
        let took = began.elapsed();
        assert_eq!(read, Some(0));
        let late = Duration::from_millis(450);
        assert!(began + took >= ends && took < late, "closed after {took:?}");
        Ok(())
    })
}
